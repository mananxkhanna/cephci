import json
import secrets
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_utilsV1 import FsUtils
from tests.cephfs.lib.cephfs_common_lib import CephFSCommonUtils
from utility.log import Log

log = Log(__name__)

NETCUT_LOG = "/tmp/netcut_60.log"
NETCUT_PID_FILE = "/tmp/netcut_60.pid"


def _find_laggy_since(fs_dump, target_name):
    """Return laggy_since for target MDS name from ``ceph fs dump`` JSON, else None."""
    if not fs_dump or not target_name:
        return None
    for s in fs_dump.get("standbys") or []:
        name = s.get("name") or ""
        if name == target_name or target_name in name:
            return s.get("laggy_since")
    for fs in fs_dump.get("filesystems") or []:
        info = (fs.get("mdsmap") or {}).get("info") or {}
        if not isinstance(info, dict):
            continue
        for ent in info.values():
            if not isinstance(ent, dict):
                continue
            name = ent.get("name") or ""
            if name == target_name or target_name in name:
                return ent.get("laggy_since")
    return None


def _sample_standby_target(client, fs_name, target_name):
    """One mid-cut / post-restore sample of standby-replay map for target MDS."""
    sample = {
        "t": time.time(),
        "standby_replay_names": [],
        "target_in_map": False,
        "target_state": None,
        "laggy_since": None,
    }
    try:
        out, _ = client.exec_command(
            sudo=True,
            cmd=f"ceph fs status {fs_name} --format json",
            check_ec=False,
        )
        status = json.loads(out) if out and str(out).strip() else {}
        mdsmap = status.get("mdsmap") or []
        sample["standby_replay_names"] = [
            m.get("name") for m in mdsmap if m.get("state") == "standby-replay"
        ]
        target_entry = next(
            (m for m in mdsmap if m.get("name") == target_name),
            None,
        )
        if target_entry is None:
            # hostname substring match (name form fs.host.hash)
            target_entry = next(
                (
                    m
                    for m in mdsmap
                    if target_name in (m.get("name") or "")
                    or (m.get("name") or "") in target_name
                ),
                None,
            )
        if target_entry:
            sample["target_in_map"] = True
            sample["target_state"] = target_entry.get("state")
    except Exception as ex:
        log.warning("fs status sample failed: %s", ex)

    try:
        out, _ = client.exec_command(
            sudo=True, cmd="ceph fs dump --format json", check_ec=False
        )
        dump = json.loads(out) if out and str(out).strip() else {}
        sample["laggy_since"] = _find_laggy_since(dump, target_name)
    except Exception as ex:
        log.warning("fs dump sample failed: %s", ex)

    try:
        health, _ = client.exec_command(
            sudo=True, cmd="ceph health detail", check_ec=False
        )
        sample["health_detail"] = (health or "").strip()[:2000]
    except Exception as ex:
        log.warning("health detail sample failed: %s", ex)
        sample["health_detail"] = ""

    return sample


def _target_thrown_midcut(sample):
    """True if sample shows target marked laggy or no longer standby-replay."""
    if sample.get("laggy_since") is not None:
        return True
    state = sample.get("target_state")
    if state is None:
        # not in mdsmap at all during cut → treated as thrown out of standby-replay
        return not sample.get("target_in_map")
    return state != "standby-replay"


def _start_netcut_background(node, script_name, ip, seconds):
    """Start network_disconnect.sh in background; return remote pid string."""
    cmd = (
        f"nohup bash /root/{script_name} {ip} {seconds} "
        f">{NETCUT_LOG} 2>&1 & echo $! | tee {NETCUT_PID_FILE}"
    )
    out, _ = node.exec_command(sudo=True, cmd=cmd, check_ec=False)
    pid = (out or "").strip().splitlines()[-1].strip() if out else ""
    log.info("Started background netcut pid=%s for %ss on %s", pid, seconds, ip)
    return pid


def _netcut_pid_alive(node, pid):
    if not pid:
        return False
    out, _ = node.exec_command(
        sudo=True,
        cmd=f"kill -0 {pid} 2>/dev/null && echo yes || echo no",
        check_ec=False,
    )
    return (out or "").strip() == "yes"


def _wait_netcut_done(node, pid, extra_timeout=30):
    deadline = time.time() + extra_timeout
    while time.time() < deadline and _netcut_pid_alive(node, pid):
        time.sleep(2)
    try:
        log_out, _ = node.exec_command(
            sudo=True, cmd=f"tail -n 50 {NETCUT_LOG}", check_ec=False
        )
        log.info("netcut log tail:\n%s", log_out)
    except Exception as ex:
        log.warning("Could not read netcut log: %s", ex)


def _dump_midcut_evidence(client, fs_name, samples, reason):
    """Log mid-cut samples + current map before FS tear-down."""
    log.error("=== mid-cut evidence dump (%s) ===", reason)
    for i, s in enumerate(samples or []):
        log.error(
            "sample[%s] t=%s standby=%s target_in_map=%s state=%s laggy_since=%s",
            i,
            s.get("t"),
            s.get("standby_replay_names"),
            s.get("target_in_map"),
            s.get("target_state"),
            s.get("laggy_since"),
        )
        if s.get("health_detail"):
            log.error("sample[%s] health_detail:\n%s", i, s.get("health_detail"))
    if not client or not fs_name:
        return
    try:
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph fs status {fs_name} --format json", check_ec=False
        )
        log.error("final fs status json:\n%s", out)
    except Exception as ex:
        log.warning("final fs status dump failed: %s", ex)
    try:
        out, _ = client.exec_command(
            sudo=True, cmd="ceph fs dump --format json", check_ec=False
        )
        # Truncate huge dump in log
        text = out or ""
        log.error("final fs dump json (trunc):\n%s", text[:8000])
    except Exception as ex:
        log.warning("final fs dump failed: %s", ex)
    try:
        out, _ = client.exec_command(
            sudo=True, cmd="ceph health detail", check_ec=False
        )
        log.error("final health detail:\n%s", out)
    except Exception as ex:
        log.warning("final health detail failed: %s", ex)


def _run_60s_netcut_with_midcut_poll(
    client, fs_name, target_node, target_mds_name, script_name, pre_standby_names
):
    """
    Background 60s network cut + mid-cut sampling.

    Pass if any mid-cut sample shows the target daemon marked laggy or no longer
    standby-replay. Post-restore name-list equality alone is not the sole fail
    criterion (same daemon name can reappear after restore).
    """
    samples = []
    ip = target_node.ip_address
    pid = _start_netcut_background(target_node, script_name, ip, 60)
    time.sleep(1)

    poll_deadline = time.time() + 70
    while time.time() < poll_deadline:
        sample = _sample_standby_target(client, fs_name, target_mds_name)
        samples.append(sample)
        log.info(
            "mid-cut sample: standby=%s target_state=%s laggy_since=%s",
            sample.get("standby_replay_names"),
            sample.get("target_state"),
            sample.get("laggy_since"),
        )
        if not _netcut_pid_alive(target_node, pid):
            log.info("netcut process exited; stop mid-cut polling")
            break
        time.sleep(5)

    _wait_netcut_done(target_node, pid, extra_timeout=30)
    post = _sample_standby_target(client, fs_name, target_mds_name)
    samples.append(post)
    log.info(
        "post-restore sample: standby=%s target_state=%s laggy_since=%s",
        post.get("standby_replay_names"),
        post.get("target_state"),
        post.get("laggy_since"),
    )
    # Secondary: classic name-list compare (log only).
    post_names = post.get("standby_replay_names") or []
    log.info(
        "post-restore name-list compare: before=%s after=%s equal=%s",
        pre_standby_names,
        post_names,
        pre_standby_names == post_names,
    )

    midcut = samples[:-1] if len(samples) > 1 else samples
    if any(_target_thrown_midcut(s) for s in midcut):
        log.info(
            "PASS (60s): mid-cut evidence shows target laggy or left standby-replay"
        )
        for s in samples:
            log.info("sample: %s", s)
        return samples, True

    # No mid-cut throw — fail (product or partition semantics); log all samples.
    log.error(
        "FAIL (60s): no mid-cut laggy/standby-replay drop for %s; "
        "post-restore names equal_pre=%s",
        target_mds_name,
        pre_standby_names == post_names,
    )
    for s in samples:
        log.error("sample: %s", s)
    return samples, False


def run(ceph_cluster, **kw):
    fuse_mount_dir = None
    client1 = None
    fs_util = None
    fs_name = None
    standby_reply_mdss_objs = []
    midcut_samples = []
    test_failed = False
    try:
        """
         CEPH-83575624 - when a standby-replay node is laggy it should be thrown out from the MDS map
                        if the beacon grace period reaches 15sec.

        Steps:
        1. Create filesystem
        2. mount the Fs and set mas mds 2
        3. set allow_standby_replay to true/1
        4. write data
        5. collect standby reply nodes
        6. Stop the network for 10 sec on the first stnadby reply node
        7. verify if there is change in stnadby nodes
        8. Stop the network for 60 sec (background) and poll fs map mid-cut
        9. Pass if mid-cut shows laggy / standby-replay drop (not post-restore names alone)

        Cleanup:
        1. unmount the FS
        2. Remove FS

        """
        tc = "CEPH-83575781"
        log.info("Running cephfs %s test case" % (tc))
        test_data = kw.get("test_data")
        fs_util = FsUtils(ceph_cluster, test_data=test_data)
        config = kw.get("config")
        clients = ceph_cluster.get_ceph_objects("client")
        build = config.get("build", config.get("rhbuild"))
        fs_util.prepare_clients(clients, build)
        fs_util.auth_list(clients)
        client1 = clients[0]
        fs_name = "cephfs_mds_laggy"
        file = "network_disconnect.sh"
        # File logs + debug before the network cut so suite ceph_logs tars
        # keep mon/MDS trails (defaults go to journald and are not collected).
        daemons_value = {"mds": 10, "mon": 10}
        if fs_util.enable_logs(client1, daemons_value):
            raise CommandFailed(f"Failed to enable mds/mon file logs: {daemons_value}")
        for beacon_key in (
            "mds_beacon_grace",
            "mds_beacon_interval",
            "mds_beacon_mon_down_grace",
        ):
            out, _ = client1.exec_command(
                sudo=True, cmd=f"ceph config get mds {beacon_key}"
            )
            log.info(f"{beacon_key}={out.strip()}")
        fs_util.create_fs(client1, fs_name)
        mds_nodes = ceph_cluster.get_nodes("mds")
        host_list = [node.hostname for node in mds_nodes]
        hosts = " ".join(host_list)
        client1.exec_command(
            sudo=True,
            cmd=f"ceph orch apply mds {fs_name} --placement='5 {hosts}'",
            check_ec=False,
        )
        fs_util.set_max_mds(client1, fs_name, 2)
        client1.exec_command(
            sudo=True, cmd=f"ceph fs set {fs_name} allow_standby_replay 1"
        )
        fs_util.wait_for_mds_process(client1, fs_name)
        # wait for active mds to be 2
        cephfs_common_utils = CephFSCommonUtils(ceph_cluster)
        if cephfs_common_utils.wait_for_two_active_mds(client1, fs_name):
            raise CommandFailed("Failed to wait for 2 active mds")
        fuse_mount_dir = "/mnt/fuse_" + "".join(
            secrets.choice(string.ascii_uppercase + string.digits) for i in range(5)
        )
        fs_util.fuse_mount(
            [client1],
            fuse_mount_dir,
            new_client_hostname="admin",
            extra_params=f" --client_fs {fs_name}",
        )
        client1.exec_command(
            sudo=True,
            cmd=f"cd {fuse_mount_dir};"
            f"mkdir subdir;"
            f"dd if=/dev/urandom of=subdir/sixmegs bs=1M conv=fdatasync count=6 seek=0;",
        )

        standby_reply_mdss = fs_util.get_standby_replay_mdss(client1, fs_name=fs_name)
        if not standby_reply_mdss:
            raise CommandFailed("No standby-replay MDS found before network cut")
        standby_reply_mdss_objs = [
            ceph_cluster.get_node_by_hostname(i.split(".")[1])
            for i in standby_reply_mdss
        ]
        target_mds_name = standby_reply_mdss[0]
        standby_reply_mdss_objs[0].upload_file(
            sudo=True,
            src="tests/cephfs/cephfs_bugs/network_disconnect.sh",
            dst=f"/root/{file}",
        )
        out, rc = client1.exec_command(
            sudo=True,
            cmd=f"ceph fs status {fs_name}",
        )
        log.info(out)
        # 10s cut: still synchronous; expect no change.
        standby_reply_mdss_objs[0].exec_command(
            sudo=True,
            cmd=f"bash /root/{file} {standby_reply_mdss_objs[0].ip_address} 10",
        )
        out, rc = client1.exec_command(
            sudo=True,
            cmd=f"ceph fs status {fs_name}",
        )
        log.info(out)
        standby_reply_mdss_10 = fs_util.get_standby_replay_mdss(
            client1, fs_name=fs_name
        )
        standby_reply_mdss_objs_10 = [
            ceph_cluster.get_node_by_hostname(i.split(".")[1])
            for i in standby_reply_mdss_10
        ]
        if standby_reply_mdss != standby_reply_mdss_10:
            if standby_reply_mdss_objs[0].hostname not in [
                o.hostname for o in standby_reply_mdss_objs_10
            ]:
                log.info(
                    f"Standby nodes has changed\n "
                    f"Before : {standby_reply_mdss} \n After : {standby_reply_mdss_10}"
                )
                return 0
            raise CommandFailed(
                f"Standby nodes has changed\n Before : {standby_reply_mdss} \n After : {standby_reply_mdss_10}"
            )

        # 60s cut: background + mid-cut poll (prove laggy / throw vs harness timing).
        midcut_samples, passed = _run_60s_netcut_with_midcut_poll(
            client1,
            fs_name,
            standby_reply_mdss_objs[0],
            target_mds_name,
            file,
            standby_reply_mdss,
        )
        if not passed:
            test_failed = True
            _dump_midcut_evidence(
                client1, fs_name, midcut_samples, reason="60s mid-cut fail"
            )
            raise CommandFailed(
                f"Standby-replay target {target_mds_name} was not marked laggy / "
                f"thrown out during 60s network cut (mid-cut poll). "
                f"Before standby list: {standby_reply_mdss}"
            )

        return 0

    except CommandFailed as e:
        test_failed = True
        log.error(e)
        log.error(traceback.format_exc())
        return 1
    except Exception as e:
        test_failed = True
        log.error(e)
        log.error(traceback.format_exc())
        return 1
    finally:
        if test_failed and midcut_samples:
            _dump_midcut_evidence(
                client1, fs_name, midcut_samples, reason="finally before tear-down"
            )
        if fuse_mount_dir and client1:
            client1.exec_command(
                sudo=True, cmd=f"umount {fuse_mount_dir}", check_ec=False
            )
            client1.exec_command(
                sudo=True, cmd=f"rm -rf {fuse_mount_dir}", check_ec=False
            )
        if client1 and fs_name:
            client1.exec_command(
                sudo=True, cmd=f"ceph fs set {fs_name} allow_standby_replay 0"
            )
            client1.exec_command(
                sudo=True, cmd="ceph config set mon mon_allow_pool_delete true"
            )
        if fs_util and client1 and fs_name:
            fs_util.remove_fs(client1, fs_name)
        if fs_util and client1:
            try:
                fs_util.disable_logs(client1, daemons=["mds", "mon"])
            except Exception as e:
                log.error(f"Failed to disable mds/mon file logs: {e}")
        if standby_reply_mdss_objs and fs_util and client1:
            standby_node_obj = ceph_cluster.get_ceph_objects()
            for node in standby_node_obj:
                if node.node.hostname == standby_reply_mdss_objs[0].hostname:
                    fs_util.wait_for_host_online(client1, node)
                    break
