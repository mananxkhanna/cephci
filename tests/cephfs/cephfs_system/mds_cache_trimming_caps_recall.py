import json
import math
import random
import re
import string
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_utilsV1 import FsUtils as FsUtilsV1
from tests.cephfs.cephfs_volume_management import wait_for_process
from tests.cephfs.lib.cephfs_common_lib import CephFSCommonUtils
from utility.log import Log
from utility.retry import retry

log = Log(__name__)


def test_setup(fs_util, ceph_cluster, client):
    """
    This method is Setup to create test configuration - subvolumegroup,subvolumes,nfs servers
    """
    log.info("Create fs volume if doesn't exist")
    default_fs = "cephfs-mds"
    cephfs_common_utils = CephFSCommonUtils(ceph_cluster)
    mds_nodes = ceph_cluster.get_ceph_objects("mds")
    fs_util.create_fs(client, default_fs)

    log.info("Configure/Verify 5 MDS for FS Volume, 2 Active, 3 Standyby")
    out, rc = client.exec_command(sudo=True, cmd=f"ceph fs get {default_fs}")
    out_list = out.split("\n")
    for line in out_list:
        if "max_mds" in line:
            str, max_mds_val = line.split()
            log.info(f"max_mds before test {max_mds_val}")
    out, rc = client.exec_command(
        sudo=True, cmd=f"ceph fs status {default_fs} --format json"
    )
    output = json.loads(out)
    mds_cnt = len(output["mdsmap"])
    if mds_cnt < 5:
        cmd = f'ceph orch apply mds {default_fs} --placement="5'
        for mds_nodes_iter in mds_nodes:
            cmd += f" {mds_nodes_iter.node.hostname}"
        cmd += '"'
        log.info("Adding 5 MDS to cluster")
        out, rc = client.exec_command(sudo=True, cmd=cmd)
    client.exec_command(
        sudo=True,
        cmd=f"ceph fs set {default_fs} max_mds 2",
    )
    retry_ceph_health = retry(CommandFailed, tries=4, delay=60)(
        cephfs_common_utils.wait_for_healthy_ceph
    )
    rc = retry_ceph_health(client)
    if rc:
        raise CommandFailed("cluster is in not healthy state")

    nfs_servers = ceph_cluster.get_ceph_objects("nfs")
    nfs_server = nfs_servers[0].node.hostname
    nfs_name = "cephfs-nfs"

    fs_util.create_nfs(
        client,
        nfs_cluster_name=nfs_name,
        nfs_server_name=nfs_server,
    )
    if wait_for_process(client=client, process_name=nfs_name, ispresent=True):
        log.info("ceph nfs cluster created successfully")
    else:
        raise CommandFailed("Failed to create nfs cluster")
    nfs_export_name = "/export_" + "".join(
        random.choice(string.digits) for i in range(3)
    )
    log.info(
        "Create subvolumegroup, Create subvolume in subvolumegroup and default group"
    )
    subvolumegroup = {"vol_name": default_fs, "group_name": "subvolgroup_1"}
    fs_util.create_subvolumegroup(client, **subvolumegroup)
    sv_def_1 = {
        "vol_name": default_fs,
        "subvol_name": "sv_def_1",
        "size": "5368706371",
    }
    fs_util.create_subvolume(client, **sv_def_1)
    sv_def_2 = {
        "vol_name": default_fs,
        "subvol_name": "sv_def_2",
        "size": "5368706371",
    }
    fs_util.create_subvolume(client, **sv_def_2)
    sv_non_def = {
        "vol_name": default_fs,
        "subvol_name": "sv_non_def_1",
        "group_name": "subvolgroup_1",
        "size": "5368706371",
    }
    fs_util.create_subvolume(client, **sv_non_def)
    sv_list = [sv_def_1, sv_def_2, sv_non_def]
    setup_params = {
        "default_fs": default_fs,
        "subvolumegroup": subvolumegroup,
        "sv_list": sv_list,
        "nfs_name": nfs_name,
        "nfs_export_name": nfs_export_name,
        "nfs_server": nfs_server,
        "max_mds_def": max_mds_val,
    }
    return setup_params


def set_verify_mds_config(client, mem_limit, set_config=True):
    """
    This method applies mds cache mem limit config and verifies it
    """
    if set_config:
        out, rc = client.exec_command(
            sudo=True,
            cmd=f"ceph config set mds mds_cache_memory_limit {mem_limit}",
        )
    log.info(
        f"Verify value for ceph config mds mds mds_cache_memory_limit is {mem_limit}"
    )
    out, rc = client.exec_command(
        sudo=True,
        cmd="ceph config get mds mds_cache_memory_limit",
    )
    if mem_limit not in out:
        log.error(
            f"Value for ceph config mds mds mds_cache_memory_limit is not {mem_limit}"
        )
        return 1
    return 0


def mds_cache_io(path, client):
    dir_suffix = "".join(
        random.choice(string.ascii_lowercase + string.digits) for _ in list(range(3))
    )
    io_path = f"{path}/smallfile_dir{dir_suffix}"
    cmd = f"mkdir {io_path}"
    out, rc = client.exec_command(
        sudo=True,
        cmd=cmd,
    )

    cmd = "python3 /home/cephuser/smallfile/smallfile_cli.py --operation create --threads 10 --file-size 1"
    cmd += f" --files 1000 --top {io_path} &"
    client.exec_command(
        sudo=True,
        cmd=cmd,
        timeout=3600,
    )


# Cap stress-window scan so a multi‑GB debug_mds 10 slice cannot hit the 600s SSH timeout.
_MAX_MDS_LOG_SCAN_BYTES = 200 * 1024 * 1024


def _active_mds_log_path(fsid, active_mds):
    return f"/var/log/ceph/{fsid}/ceph-mds.{active_mds}.log"


def _mds_log_size_bytes(mds_node, mds_log):
    out, _ = mds_node.exec_command(
        sudo=True,
        cmd=f"stat -c%s {mds_log}",
        check_ec=False,
    )
    out = (out or "").strip()
    if not out.isdigit():
        raise CommandFailed(f"Could not stat MDS log size for {mds_log}: {out!r}")
    return int(out)


def truncate_active_mds_log(mds_node, mds_log):
    """
    Truncate the active MDS log just before stress so evidence starts clean.

    Uses truncate -s 0 (same inode) so an already-open MDS fd keeps writing.
    """
    mds_node.exec_command(
        sudo=True,
        cmd=f"touch {mds_log} && truncate -s 0 {mds_log}",
    )
    size = _mds_log_size_bytes(mds_node, mds_log)
    if size != 0:
        raise CommandFailed(f"Failed to truncate {mds_log}; size={size}")
    log.info(f"Truncated active MDS log before stress: {mds_log}")


def check_mds_dbg_log(fsid, msg_type, mds_node, active_mds, log_start_offset=0):
    """
    Grep active MDS log only — not /var/log/ceph/<fsid>/*.

    Scans the stress window [log_start_offset, current EOF], refreshed at each
    call. If that window exceeds _MAX_MDS_LOG_SCAN_BYTES, only the trailing
    cap of the window is scanned (still within the stress phase).
    """
    msg_info = {
        "cache_used": "mds.0.cache trim bytes_used=",
        "cache_trimmed": "mds.0.cache trim_lru trimmed",
        "caps_recalled": "mds.0.server recalled",
    }
    pattern = msg_info[msg_type]
    mds_log = _active_mds_log_path(fsid, active_mds)
    end_offset = _mds_log_size_bytes(mds_node, mds_log)
    if end_offset < log_start_offset:
        raise CommandFailed(
            f"MDS log shrank/rotated during stress: {mds_log} "
            f"size={end_offset} < start_offset={log_start_offset}"
        )

    scan_start = log_start_offset
    window_len = end_offset - log_start_offset
    if window_len > _MAX_MDS_LOG_SCAN_BYTES:
        scan_start = end_offset - _MAX_MDS_LOG_SCAN_BYTES
        log.warning(
            "Stress log window %s bytes exceeds cap %s; scanning last %s bytes "
            "of window in %s [%s,%s]",
            window_len,
            _MAX_MDS_LOG_SCAN_BYTES,
            _MAX_MDS_LOG_SCAN_BYTES,
            mds_log,
            scan_start,
            end_offset,
        )

    # Fast byte-window extract (tail -c), then grep. || true → empty match is ours.
    # head -c bounds the stop at end_offset so we do not over-read past the checkpoint.
    scan_len = end_offset - scan_start
    cmd = (
        f"tail -c +{scan_start + 1} {mds_log} | head -c {scan_len} | "
        f'grep -F "{pattern}" || true'
    )
    log.info(
        "Scanning MDS dbg log window %s [%s,%s] for %r",
        mds_log,
        scan_start,
        end_offset,
        pattern,
    )
    out, _ = mds_node.exec_command(sudo=True, cmd=cmd)
    out = (out or "").strip()
    if not out:
        raise CommandFailed(
            f"No '{pattern}' in {mds_log} window [{scan_start},{end_offset}]"
        )
    mds_dbg_msgs = out.split("\n")
    if msg_type == "cache_used":
        cache_used_pct_list = []
        for line in mds_dbg_msgs:
            cache_used_list = line.split()
            _, bytes_used = cache_used_list[5].split("=")
            _, limit = cache_used_list[6].split("=")
            bytes_val = re.findall(r"(\d+)(\w+)", bytes_used)[0][0]
            limit_val = re.findall(r"(\d+)(\w+)", limit)[0][0]
            cache_used_pct = math.floor(float(int(bytes_val) / int(limit_val)) * 100)
            cache_used_pct_list.append(cache_used_pct)
        return float(max(cache_used_pct_list))
    if msg_type == "cache_trimmed":
        trimmed_items_list = []
        for line in mds_dbg_msgs:
            trim_msg_list = line.split()
            trimmed_items_list.append(int(trim_msg_list[6]))
        return max(trimmed_items_list)
    if msg_type == "caps_recalled":
        caps_recalled_list = []
        for line in mds_dbg_msgs:
            recall_msg_list = line.split()
            caps_recalled_list.append(int(recall_msg_list[5]))
        return max(caps_recalled_list)
    raise CommandFailed(f"Unknown msg_type for MDS dbg log check: {msg_type}")


def run(ceph_cluster, **kw):
    """
    CEPH-83591709 - MDS Cache Trimming and Client Caps Recall when Cache is 95% full.

    Test Steps:
    Set mds_cache_memory_limit to 1GB(1070596096)
    Configure 2 MDS for FS Volume, 2 Active, 2 Standy -Replay, 1 Standyby
    Create 3 subvolumes and mount across two clients -  1 kernel, 2 fuse
    Enable MDS debug logs
    Create dataset on both subvolumes to use for read as below,
    python3 smallfile_cli.py --operation create --threads 10 --file-size 1 --files 10000 --top /mnt/sv1/smallfile_dir/
    python3 smallfile_cli.py --operation create --threads 10 --file-size 1 --files 10000 --top /mnt/sv2/smallfile_dir/
    python3 smallfile_cli.py --operation create --threads 10 --file-size 1 --files 10000 --top /mnt/sv3/smallfile_dir/
    Capture current MDS MEM usage after write IO.
    Start parallel read IO across two clients for subvolumes as below,
    python3 /home/cephuser/smallfile/smallfile_cli.py --operation $i
      --threads 10 --file-size 1 --files 10000 --top /mnt/sv1/smallfile_dir/
    python3 /home/cephuser/smallfile/smallfile_cli.py --operation $i
      --threads 10 --file-size 1 --files 10000 --top /mnt/sv2/smallfile_dir/
    python3 /home/cephuser/smallfile/smallfile_cli.py --operation $i
      --threads 10 --file-size 1 --files 10000 --top /mnt/sv3/smallfile_dir/
    Run these read ops in background and monitor MEM usage by Active MDS, if mem usage is 95%, wait for cache trimming
    and caps recall by searching mds debug logs
    If mem usage not reached 95%, run additional io to increase mem usage as below,
    python3 /home/cephuser/smallfile/smallfile_cli.py --operation create --threads 10 --file-size 1 --files 1000 --top
    /mnt/sv3/smallfile_dir2/
    Wait for Cache trimming and caps recall message as below,
    mds.0.cache trim_lru trimmed 103 items
    mds.0.server recalled 90000 client caps

    """
    fs_util_v1 = None
    cephfs_common_utils = None
    client = None
    def_mds_mem = None
    mnt_info = {}
    sv_list = []
    fs_name = "cephfs-mds"
    group_name = None

    try:
        fs_util_v1 = FsUtilsV1(ceph_cluster)
        cephfs_common_utils = CephFSCommonUtils(ceph_cluster)
        mds_nodes = ceph_cluster.get_ceph_objects()
        clients = ceph_cluster.get_ceph_objects("client")
        config = kw.get("config")
        osp_cred = config.get("osp_cred")
        build = config.get("build", config.get("rhbuild"))

        if config.get("cloud-type") == "openstack":
            os_cred = osp_cred.get("globals").get("openstack-credentials")
            params = {}
            params["username"] = os_cred["username"]
            params["password"] = os_cred["password"]
            params["auth_url"] = os_cred["auth-url"]
            params["auth_version"] = os_cred["auth-version"]
            params["tenant_name"] = os_cred["tenant-name"]
            params["service_region"] = os_cred["service-region"]
            params["domain_name"] = os_cred["domain"]
            params["tenant_domain_id"] = os_cred["tenant-domain-id"]
            params["cloud_type"] = "openstack"
        elif config.get("cloud-type") == "ibmc":
            pass
        else:
            pass
        fs_util_v1.prepare_clients(clients, build)
        fs_util_v1.auth_list(clients)
        client = clients[0]
        mon_node_ip = fs_util_v1.get_mon_node_ips()
        mon_node_ip = ",".join(mon_node_ip)
        log.info("Save current MDS Cache memory limit")
        out, rc = client.exec_command(
            sudo=True,
            cmd="ceph config get mds mds_cache_memory_limit",
        )
        def_mds_mem = out.strip()
        crash_status_before = fs_util_v1.get_crash_ls_new(client)
        log.info(f"Crash status before Test: {crash_status_before}")

        log.info("Set MDS Cache memory limit to 600MB and verify")
        set_verify_mds_config(client, "629145600")
        log.info("Setup test configuration")
        setup_params = test_setup(fs_util_v1, ceph_cluster, client)
        if setup_params == 1:
            log.error("Test setup failed")
            return 1
        fs_name = setup_params["default_fs"]
        sv_list = setup_params["sv_list"]
        group_name = setup_params["subvolumegroup"]["group_name"]
        mnt_params = {
            "client": clients[1],
            "fs_util": fs_util_v1,
            "fs_name": fs_name,
            "export_created": 0,
        }
        nfs_params = {
            "nfs_name": setup_params["nfs_name"],
            "nfs_export_name": setup_params["nfs_export_name"],
            "nfs_server": setup_params["nfs_server"],
        }
        mnt_info = {}
        for sv in sv_list:
            mnt_type = random.choice(["fuse", "kernel", "nfs"])
            if mnt_type == "nfs":
                mnt_params.update(nfs_params)
            cmd = f"ceph fs subvolume getpath {fs_name} {sv['subvol_name']}"
            if sv.get("group_name"):
                cmd += f" {sv['group_name']}"
            out, rc = client.exec_command(
                sudo=True,
                cmd=cmd,
            )
            sv_path = out.strip()
            mnt_client = random.choice(clients)
            mnt_params.update({"mnt_path": sv_path, "client": mnt_client})
            path, _ = fs_util_v1.mount_ceph(mnt_type, mnt_params)

            mnt_info.update({sv["subvol_name"]: {"path": path, "client": mnt_client}})

        out, rc = client.exec_command(
            cmd=f"ceph fs status {fs_name} -f json", client_exec=True
        )
        log.info(out)
        parsed_data = json.loads(out)
        for mds in parsed_data.get("mdsmap"):
            if mds.get("rank") == 0 and mds.get("state") == "active":
                active_mds = mds["name"]

        log.info(f"Active MDS : {active_mds}")
        for mds_nodes_iter in mds_nodes:
            if mds_nodes_iter.node.hostname in active_mds:
                active_mds_node = mds_nodes_iter
        daemons_value = {"mds": 10}
        fs_util_v1.enable_logs(client, daemons_value)
        fsid = fs_util_v1.get_fsid(client)
        mds_log = _active_mds_log_path(fsid, active_mds)
        # Clean slate just before stress; start offset anchors the scan window.
        truncate_active_mds_log(active_mds_node, mds_log)
        log_start_offset = _mds_log_size_bytes(active_mds_node, mds_log)

        log.info("Start MDS Load to increase MEM usage by 130%")
        fs_util_v1.mds_mem_cpu_load(
            client, 110, 50, active_mds, active_mds_node, sv_list, mnt_info
        )
        mds_mem_used_pct, _ = fs_util_v1.get_mds_cpu_mem_usage(
            client, active_mds, active_mds_node
        )
        if mds_mem_used_pct < 100:
            log.error(
                "Could not suceed in increasing MDS MEM usage by atleast 100% using IO"
            )
            return 1
        log.info(f"MDS MEM usage : MEM - {mds_mem_used_pct}")

        retry_cnt = 3
        while retry_cnt > 0:
            msg_type = "cache_used"
            # end bound = EOF at each check (refreshed inside check_mds_dbg_log)
            mds_cache_used_pct = check_mds_dbg_log(
                fsid,
                msg_type,
                active_mds_node,
                active_mds,
                log_start_offset=log_start_offset,
            )
            log.info(f"mds_cache_used_pct:{mds_cache_used_pct}")
            if mds_cache_used_pct < 95:
                sv_iter = random.choice(sv_list)
                io_path = mnt_info[sv_iter["subvol_name"]]["path"]
                mnt_client = mnt_info[sv_iter["subvol_name"]]["client"]
                mds_cache_io(io_path, mnt_client)
                retry_cnt -= 1
            else:
                retry_cnt = 0
        msg_type = "cache_trimmed"
        trimmed_items = check_mds_dbg_log(
            fsid,
            msg_type,
            active_mds_node,
            active_mds,
            log_start_offset=log_start_offset,
        )
        msg_type = "caps_recalled"
        caps_recalled = check_mds_dbg_log(
            fsid,
            msg_type,
            active_mds_node,
            active_mds,
            log_start_offset=log_start_offset,
        )
        log.info(
            f"Cache items trimmed : {trimmed_items},Caps Recalled : {caps_recalled}"
        )
        if trimmed_items == 0 or caps_recalled == 0:
            log.error(
                "Unexpected : Either Cache items trimmed or Caps Recalled is zero"
            )
            return 1

        return 0

    except Exception as e:
        log.error(e)
        log.error(traceback.format_exc())
        return 1
    finally:
        log.info("Cleaning up the system")
        if client and fs_util_v1:
            try:
                fs_util_v1.disable_logs(client, ["mds"])
            except Exception as cleanup_exc:
                log.warning("disable_logs failed during cleanup: %s", cleanup_exc)
            if def_mds_mem:
                log.info(f"Setting MDS cache mem limit back to {def_mds_mem}")
                client.exec_command(
                    sudo=True,
                    cmd=f"ceph config set mds mds_cache_memory_limit {def_mds_mem}",
                    check_ec=False,
                )
            try:
                crash_status_after = fs_util_v1.get_crash_ls_new(client)
                log.info(f"Crash status after Test: {crash_status_after}")
            except Exception as cleanup_exc:
                log.warning("get_crash_ls_new failed during cleanup: %s", cleanup_exc)

            for sv in mnt_info:
                try:
                    mnt_info[sv]["client"].exec_command(
                        sudo=True,
                        cmd=f"umount -l {mnt_info[sv]['path']}",
                        check_ec=False,
                    )
                except Exception as cleanup_exc:
                    log.warning("umount failed during cleanup: %s", cleanup_exc)
            for sv in sv_list:
                try:
                    fs_util_v1.remove_subvolume(
                        client,
                        fs_name,
                        sv["subvol_name"],
                        validate=False,
                        group_name=sv.get("group_name", None),
                        check_ec=False,
                    )
                except Exception as cleanup_exc:
                    log.warning(
                        "remove_subvolume failed during cleanup: %s", cleanup_exc
                    )
            if group_name:
                try:
                    fs_util_v1.remove_subvolumegroup(
                        client,
                        fs_name,
                        group_name,
                        validate=False,
                        check_ec=False,
                    )
                except Exception as cleanup_exc:
                    log.warning(
                        "remove_subvolumegroup failed during cleanup: %s", cleanup_exc
                    )
            try:
                fs_util_v1.remove_fs(client, fs_name, validate=False, check_ec=False)
            except Exception as cleanup_exc:
                log.warning("remove_fs failed during cleanup: %s", cleanup_exc)

            # Health gate after cleanup; align with setup (tolerates CEPHADM_STRAY_DAEMON).
            if cephfs_common_utils is None:
                cephfs_common_utils = CephFSCommonUtils(ceph_cluster)
            if cephfs_common_utils.wait_for_healthy_ceph(client, 300):
                log.error(
                    "Cluster health is not OK even after waiting for 300secs "
                    "(after cleanup; non-blocking)"
                )
                try:
                    health_detail, _ = client.exec_command(
                        sudo=True, cmd="ceph health detail", check_ec=False
                    )
                    orch_ps, _ = client.exec_command(
                        sudo=True, cmd="ceph orch ps", check_ec=False
                    )
                    log.error("ceph health detail:\n%s", health_detail)
                    log.error("ceph orch ps:\n%s", orch_ps)
                except Exception as health_exc:
                    log.warning(
                        "Failed to collect health detail / orch ps: %s", health_exc
                    )
            else:
                log.info("Cluster Health is OK")
