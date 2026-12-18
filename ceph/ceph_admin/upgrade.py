"""Module that interfaces with ceph orch upgrade CLI."""

import os
import re
from datetime import datetime, timedelta
from json import JSONDecodeError, loads
from time import sleep
from typing import Dict

from looseversion import LooseVersion
from packaging.version import Version

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from utility.log import Log

from ..utils import get_daemon_versions
from .common import config_dict_to_string
from .typing_ import OrchProtocol

LOG = Log(__name__)


class UpgradeFailure(Exception):
    pass


# Name of the file, written next to the test log, that always receives the
# upgrade diagnostics regardless of the console/log level of the run.
DIAG_FILE = "upgrade_diagnostics.log"

# Maximum characters of one diagnostics section echoed to the test log. The
# complete text is always kept in DIAG_FILE.
DIAG_LOG_LIMIT = 4000

# Repetitive mgr output that drowns a tail of the journal or log file.
# The last two terms drop the lines of pretty-printed JSON dumps. "Got code 0"
# and _retry_failed_operations only look like errors.
_NOISE = (
    "prometheus DEBUG|pgmap v|smb\\.|rbd_support|urllib3|balancer DEBUG|"
    "get_store|drive_selection|pg_autoscaler|prefix.: .smb show|mgr_util|"
    "Got code 0 from failed|_retry_failed_operations|ceph_store_get|"
    '^[[:space:]]+["{}]|^[]}]'
)
# Lines worth keeping when looking for the reason a daemon did not start.
_SIGNAL = (
    "error|fail|exception|traceback|keyring|auth|unable|denied|no such|"
    "timed out|refused|killed"
)
# cephadm.log lines that carry secrets (deploy config has keyrings,
# registry-login has the registry password). Never leave the node.
_CEPHADM_SKIP = "Loaded deploy configuration|registry-login"
_DEPLOY_PATTERN = "Redeploy daemon|'_orch', 'deploy'"
# Newest cephadm.log files, including the rotated (possibly gzipped) ones.
_CEPHADM_LOGS = "$(ls -tr /var/log/ceph/cephadm.log* 2>/dev/null | tail -n 3)"

_KEY_RE = re.compile(r"AQ[A-Za-z0-9+/]{30,}={0,2}")
_PASSWORD_RE = re.compile(
    r"(registry[-_]password['\"]?[\s:=,]+['\"]?)[^\s'\",\]]+", re.IGNORECASE
)
_FAILED_DAEMON_RE = re.compile(r"daemon (\S+) on (\S+) is in (\S+) state")


def _mask(text):
    """Return text with ceph keys and registry passwords masked."""
    return _PASSWORD_RE.sub(r"\1<masked>", _KEY_RE.sub("<masked-key>", str(text)))


def _diag_dir():
    """Return the directory of the current test log, or None."""
    for handler in LOG.logger.handlers:
        base = getattr(handler, "baseFilename", None)
        if base:
            return os.path.dirname(base)
    return None


def _diag_write(text):
    """Append text to the diagnostics file. Never raises."""
    directory = _diag_dir()
    if not directory:
        return
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(
            os.path.join(directory, DIAG_FILE), "a", encoding="utf-8", errors="replace"
        ) as handle:
            handle.write(f"{stamp} {_mask(text)}\n")
    except OSError as err:
        LOG.warning("Unable to write %s: %s", DIAG_FILE, err)


def _diag(title, body="", error=True):
    """
    Record one diagnostics section.

    The complete, masked text always goes to DIAG_FILE. It is also logged, cut
    to DIAG_LOG_LIMIT characters, at ERROR (survives --log-level ERROR) or at
    WARNING.

    Args:
        title (str): Section heading.
        body (str): Section content.
        error (bool): Log at ERROR when True, else at WARNING.
    """
    text = _mask(f"{title}\n{body}" if body else title)
    _diag_write(text)
    if len(text) > DIAG_LOG_LIMIT:
        text = (
            f"{text[:DIAG_LOG_LIMIT]}\n... {len(text) - DIAG_LOG_LIMIT} more "
            f"characters in {DIAG_FILE}"
        )
    (LOG.error if error else LOG.warning)("%s", text)


def _journal_cmds(unit, lines):
    """Commands reading the unit journal without the repetitive noise."""
    base = (
        f"journalctl -u {unit} --since '-30min' --no-pager | "
        f"grep -a -v -E '{_NOISE}'"
    )
    return (
        f"{base} | tail -n {lines}",
        f"{base} | grep -a -i -E '{_SIGNAL}' | tail -n {lines}",
    )


def _logfile_cmd(fsid, name, lines):
    """Command reading the newest daemon log files, rotated ones included."""
    files = f"$(ls -tr /var/log/ceph/{fsid}/ceph-{name}.log* 2>/dev/null | tail -n 2)"
    return f"zcat -f {files} </dev/null | grep -a -v -E '{_NOISE}' | tail -n {lines}"


def _deploy_timeline_cmd(lines=80):
    """Command listing cephadm redeploys and the image each one used."""
    return (
        f'zcat -f {_CEPHADM_LOGS} </dev/null | grep -a -E "{_DEPLOY_PATTERN}" '
        f"| cut -c1-260 | tail -n {lines}"
    )


def _run_on_node(node, hostname, title, cmd, error=True, timeout=120):
    """Run a best effort command on a node and record its output."""
    try:
        out, err = node.exec_command(
            sudo=True, cmd=cmd, check_ec=False, timeout=timeout
        )
        _diag(f"{title} on {hostname} '{cmd}':", f"{out}\n{err or ''}", error)
    except Exception as err:  # noqa
        _diag(f"{title} on {hostname} '{cmd}' failed: {err}", error=error)


def _collect_cephadm_log(node, hostname, error=True):
    """
    Copy the node's cephadm.log (rotated files included, secrets removed on
    the node) into the test log directory, so the evidence does not depend on
    the harness log collector.
    """
    directory = _diag_dir()
    if not directory:
        return
    remote = "/tmp/cephadm_diag.log"
    local = os.path.join(directory, f"upgrade_diag_{hostname}_cephadm.log")
    try:
        node.exec_command(
            sudo=True,
            cmd=(
                f"zcat -f {_CEPHADM_LOGS} </dev/null | "
                f"grep -a -v -E '{_CEPHADM_SKIP}' | tail -n 200000 > {remote}"
            ),
            check_ec=False,
            timeout=300,
        )
        node.download_file(src=remote, dst=local, sudo=True)
        node.exec_command(sudo=True, cmd=f"rm -f {remote}", check_ec=False)
        _diag(f"cephadm.log of {hostname} saved to {local}", error=error)
    except Exception as err:  # noqa
        _diag(f"cephadm.log of {hostname} not collected: {err}", error=error)


class UpgradeMixin:
    """CLI that list daemons known to orchestrator."""

    def start_upgrade(self: OrchProtocol, config: Dict):
        """
        Execute the command ceph orch start <args>.

        Args:
            config (Dict): The key/value pairs passed from the test case.

        Example::

            Testing ceph orch upgrade

            config:
                service: upgrade
                command: start
                base_cmd_args:
                    verbose: true
                    format: json | json-pretty | xml | xml-pretty | plain | yaml
                args:
                    image: "latest"         # pick latest image from config
                    version: 16.0.0         # Not supported
                    daemon_types: "mon,mgr" # Optional: comma-separated daemon types
                    hosts: "host1,host2"    # Optional: comma-separated host names
                    services: "mon,mgr"     # Optional: comma-separated service names

        """
        cmd = ["ceph", "orch"]

        if config and config.get("base_cmd_args"):
            base_cmd_args = config_dict_to_string(config["base_cmd_args"])
            cmd.append(base_cmd_args)

        cmd.append("upgrade start")

        args = config.get("args")
        if args and "image" in args:
            cmd.append(f"--image {self.config.get('container_image')}")

        # Add optional daemon_types argument
        if args and "daemon_types" in args:
            cmd.append(f"--daemon_types {args['daemon_types']}")

        # Add optional hosts argument
        if args and "hosts" in args:
            cmd.append(f"--hosts {args['hosts']}")

        # Add optional services argument
        if args and "services" in args:
            cmd.append(f"--services {args['services']}")

        skip_license = None
        if (args and "skip_license" in args) or config.get("skip_license"):
            skip_license = True

        # IBM Storage Ceph 9.1 and greater would require license acceptance
        # There is '--automatically-accept-license' option
        if (
            config.get("product") == "ibm"
            and LooseVersion(str(config.get("release"))) >= LooseVersion("9.1")
            and not skip_license
        ):
            LOG.debug("Ceph product: %s", config.get("product"))
            LOG.debug("Target version: %s", config.get("release"))
            mgr_version_common, mgr_version_downstream = get_daemon_versions(
                node=self, daemon_type="mgr"
            )
            LOG.debug("MGR common version: %s", mgr_version_common)
            LOG.debug("MGR downstream version: %s", mgr_version_downstream)
            common_ver_check = mgr_version_common and Version(
                mgr_version_common
            ) >= Version("20.2.1")
            downstream_ver_check = mgr_version_downstream and Version(
                mgr_version_downstream
            ) >= Version("9.9.1.0")
            if common_ver_check or downstream_ver_check:
                cmd.append("--automatically-accept-license")

        return self.shell(args=cmd)

    def upgrade_status(self: OrchProtocol, timeout: int = 600, interval: int = 10):
        """
        Execute the command ceph orch status.

        Returns:
            upgrade Status (Dict)

        """
        cmd = ["ceph", "orch", "upgrade", "status"]

        # these additional checks are in place because the fix is currently
        # available in only 9.1, once back-ported to all relevant versions,
        # retry mechanism can be removed completely
        # determine mgr version to decide retry logic
        # check if active mgr daemon has upgraded to 9.1 or above
        out, _ = self.shell(args=["ceph", "mgr", "stat"])
        active_mgr = loads(out)["active_name"]
        LOG.debug("Active Mgr for the cluster: %s", active_mgr)
        mgr_version_common, mgr_version_downstream = get_daemon_versions(
            node=self, daemon_type="mgr", daemon_id=active_mgr
        )
        LOG.debug("MGR common version: %s", mgr_version_common)
        LOG.debug("MGR downstream version: %s", mgr_version_downstream)

        common_ver_check = mgr_version_common and Version(
            mgr_version_common
        ) >= Version("20.2.1")
        downstream_ver_check = mgr_version_downstream and Version(
            mgr_version_downstream
        ) >= Version("9.9.1.0")

        needs_retry = not (common_ver_check or downstream_ver_check)

        if not needs_retry:
            LOG.debug("------- Skipping retry workaround -------")
            out, _ = self.shell(args=cmd)
        else:
            # Retry upgrade command for interval time until it pass till timeout
            for w in WaitUntil(timeout=timeout, interval=interval):
                try:
                    out, _ = self.shell(args=cmd)
                except CommandFailed as e:
                    msg = f"Upgrade command status failed due to error - {e},"
                    msg += f"\n\nRetrying upgrade status after {interval}..."
                    LOG.info(msg)

                    # Continue in case command fails
                    continue

                # Break in case no exception raised
                break

            # Check if command is even after timeout
            if w.expired:
                msg = f"Upgrade status failed even after {timeout} sec "
                msg += "due to mgr loading issue. "
                msg += "Refer Bzs 2314146, 2313471, 2361844."
                raise CommandFailed(msg)

        try:
            return loads(out)
        except JSONDecodeError:
            pass  # Not valid JSON, move to next check

        if "There are no upgrades in progress currently." in out:
            return {"in_progress": False}

        raise CommandFailed(
            "Command 'ceph orch upgrade status' returned unexpected output: '{}'".format(
                out
            )
        )

    def upgrade_check(self: OrchProtocol, image):
        """
        Check the service versions available against targeted version

        Args:
            image (Str): image name

        Returns:
            status (Dict)
        """
        out, _ = self.shell(
            args=["ceph", "orch", "upgrade", "check", f"--image {image}"]
        )
        LOG.info("check upgrade : %s" % out)
        return loads(out)

    def get_unhealthy_hosts(self: OrchProtocol):
        """
        Return the orchestrator hosts whose status is not empty (e.g. offline).

        Returns:
            List of dicts from 'ceph orch host ls -f json' with a non-empty status.
        """
        out, _ = self.shell(
            args=["ceph", "orch", "host", "ls", "-f", "json"], timeout=60
        )
        return [host for host in loads(out) if host.get("status")]

    def get_failed_daemons(self: OrchProtocol):
        """
        Return the daemons cephadm reports in CEPHADM_FAILED_DAEMON.

        Only the monitors are needed, so this works while the mgr is down.

        Returns:
            List of (daemon name, hostname, state) tuples.
        """
        out, _ = self.shell(args=["ceph", "health", "detail", "-f", "json"], timeout=60)
        check = loads(out).get("checks", {}).get("CEPHADM_FAILED_DAEMON")
        if not check:
            return []

        failed = []
        for item in check.get("detail", []):
            match = _FAILED_DAEMON_RE.search(item.get("message", ""))
            if match:
                failed.append(match.groups())
        return failed

    def log_node_snapshot(self: OrchProtocol, hostname: str, error: bool = True):
        """
        Log SSH/system state taken directly on a node the orchestrator reports
        as unhealthy. Every command is best effort.

        Args:
            hostname (str): Hostname of the node, as known to the orchestrator.
            error (bool): Log at ERROR (default) or WARNING.
        """
        node = self.cluster.get_node_by_hostname(hostname)
        if node is None:
            _diag(f"Node snapshot: no harness node found for '{hostname}'", error=error)
            return

        for cmd in (
            "uptime",
            "systemctl status sshd --no-pager",
            "journalctl -u sshd --since '-30min' --no-pager | tail -n 100",
            "grep -rEi '^\\s*(MaxSessions|MaxStartups)' /etc/ssh/sshd_config "
            "/etc/ssh/sshd_config.d/",
            "ss -s",
            "dmesg | tail -n 50",
        ):
            _run_on_node(node, hostname, "Node snapshot", cmd, error, timeout=60)

    def log_daemon_logs(
        self: OrchProtocol,
        daemon_types=("mgr", "mon"),
        lines: int = 300,
        error: bool = True,
    ):
        """
        Log the recent journal and log-file tail of the given daemon types,
        read directly on each daemon's host. Repetitive mgr output is dropped
        and the journal is also searched for error-like lines. Every command is
        best effort.

        Args:
            daemon_types (tuple): Daemon types to collect (default: mgr, mon).
            lines (int): Number of trailing lines to log per source.
            error (bool): Log at ERROR (default) or WARNING.
        """
        for daemon_type in daemon_types:
            try:
                cmd = ["ceph", "orch", "ps", "--daemon_type", daemon_type]
                out, _ = self.shell(args=cmd + ["-f", "json"], timeout=120)
                daemons = loads(out)
            except Exception as err:  # noqa
                _diag(f"Daemon logs: '{daemon_type}' lookup failed: {err}", error=error)
                continue

            for daemon in daemons:
                unit = daemon.get("systemd_unit")
                hostname = daemon.get("hostname")
                name = daemon.get("daemon_name")
                node = self.cluster.get_node_by_hostname(hostname)
                if not (unit and name and node):
                    _diag(f"Daemon logs: cannot resolve {daemon}", error=error)
                    continue

                fsid = unit[len("ceph-") : unit.index("@")]
                for cmd in _journal_cmds(unit, lines) + (
                    _logfile_cmd(fsid, name, lines),
                ):
                    _run_on_node(node, hostname, f"Daemon logs {name}", cmd, error)

    def collect_host_logs(self: OrchProtocol, hostnames=None, error: bool = True):
        """
        Save the cephadm.log of the cluster nodes into the test log directory
        and log the redeploy timeline (daemon and image) of each node.

        Args:
            hostnames (list): Only these hosts. Default: every non-client node.
            error (bool): Log at ERROR (default) or WARNING.
        """
        for node in self.cluster.get_nodes(ignore="client"):
            if hostnames and node.hostname not in hostnames:
                continue
            _collect_cephadm_log(node, node.hostname, error)
            _run_on_node(
                node, node.hostname, "Deploy timeline", _deploy_timeline_cmd(), error
            )

    def log_failed_daemon(
        self: OrchProtocol,
        daemon_name: str,
        hostname: str,
        state: str,
        error: bool = True,
    ):
        """
        Log what is needed to tell why a daemon is in a failed state: the image
        configured for it, the unit status, the container, the image the unit
        runs, the journal and the cephadm.log of its host. Every command is
        best effort.

        Args:
            daemon_name (str): Daemon name, e.g. mgr.node2.abcdef.
            hostname (str): Host of the daemon.
            state (str): State reported by cephadm.
            error (bool): Log at ERROR (default) or WARNING.
        """
        _diag(f"Failed daemon {daemon_name} on {hostname}: state={state}", error=error)

        fsid = None
        for cmd in (
            ["ceph", "fsid"],
            ["ceph", "config", "get", daemon_name, "container_image"],
            ["ceph", "orch", "ps", "--daemon_type", daemon_name.split(".")[0]],
        ):
            try:
                out, _ = self.shell(args=cmd, timeout=120)
                _diag(f"Failed daemon {daemon_name} '{' '.join(cmd)}':", out, error)
                if cmd == ["ceph", "fsid"]:
                    fsid = out.strip()
            except Exception as err:  # noqa
                _diag(
                    f"Failed daemon {daemon_name} '{' '.join(cmd)}' failed: {err}",
                    error=error,
                )

        node = self.cluster.get_node_by_hostname(hostname)
        if not (fsid and node):
            _diag(f"Failed daemon {daemon_name}: cannot reach its host", error=error)
            return

        unit = f"ceph-{fsid}@{daemon_name}"
        daemon_dir = f"/var/lib/ceph/{fsid}/{daemon_name}"
        container = daemon_name.replace(".", "-")
        for cmd in (
            (
                f"systemctl status {unit} --no-pager -l | head -n 40",
                "podman ps -a --format '{{.Names}} {{.Image}} {{.Status}}' "
                f"| grep -F {fsid} | grep -F {container}",
                f"ls -la {daemon_dir}",
                f"cat {daemon_dir}/unit.image",
                f"grep -a -i image {daemon_dir}/unit.run | cut -c1-400",
            )
            + _journal_cmds(unit, 300)
            + (_logfile_cmd(fsid, daemon_name, 300),)
        ):
            _run_on_node(node, hostname, f"Failed daemon {daemon_name}", cmd, error)

        self.log_node_snapshot(hostname, error)
        self.collect_host_logs([hostname], error)

    def watch_failed_daemons(self: OrchProtocol, watch: Dict, now, timeout: int):
        """
        Capture the state of a daemon the first time cephadm reports it failed
        and escalate to the full diagnostics if it stays failed.

        Args:
            watch (Dict): State kept by the caller between calls, with keys
                          'since' (daemon name -> first seen) and 'escalated'.
            now (datetime): Current time.
            timeout (int): Seconds a daemon may stay failed before escalating.
        """
        try:
            failed = {
                name: (host, state) for name, host, state in self.get_failed_daemons()
            }
        except Exception as err:  # noqa
            LOG.warning("Upgrade failed daemon check failed: %s", err)
            return

        since = watch["since"]
        for name in [name for name in since if name not in failed]:
            _diag(
                f"Failed daemon {name} recovered after "
                f"{(now - since.pop(name)).total_seconds():.0f}s",
                error=False,
            )

        for name, (host, state) in failed.items():
            if name not in since:
                since[name] = now
                self.log_failed_daemon(name, host, state, error=False)

        if not since:
            watch["escalated"] = False
        elif not watch["escalated"] and (now - min(since.values())) >= timedelta(
            seconds=timeout
        ):
            watch["escalated"] = True
            self.log_upgrade_diagnostics(
                f"daemon(s) {sorted(since)} failed for {timeout}s"
            )

    def log_upgrade_baseline(self: OrchProtocol):
        """
        Record the cluster state the upgrade starts from (images, versions and
        configuration), written to DIAG_FILE only. Every command is best effort.
        """
        _diag("Upgrade baseline (before 'orch upgrade start')", error=False)
        for cmd in (
            ["ceph", "versions"],
            ["ceph", "orch", "ps", "-f", "json"],
            ["ceph", "config", "dump"],
            ["ceph", "health", "detail"],
        ):
            try:
                out, _ = self.shell(args=cmd, timeout=120)
                _diag_write(f"Upgrade baseline '{' '.join(cmd)}':\n{out}")
            except Exception as err:  # noqa
                _diag_write(f"Upgrade baseline '{' '.join(cmd)}' failed: {err}")

    def log_upgrade_diagnostics(self: OrchProtocol, reason: str):
        """
        Log cluster state useful for triaging a stalled upgrade.

        Everything is also written to DIAG_FILE. Every command is best effort;
        a failure is logged and skipped.

        Args:
            reason (str): Why the diagnostics are being collected.
        """
        _diag(f"Upgrade diagnostics ({reason})")
        for cmd in (
            ["ceph", "health", "detail"],
            ["ceph", "orch", "host", "ls", "--detail"],
            ["ceph", "orch", "ps"],
            ["ceph", "orch", "ps", "-f", "json"],
            ["ceph", "versions"],
            ["ceph", "config", "dump"],
            ["ceph", "orch", "upgrade", "status", "-f", "json"],
            ["ceph", "mgr", "dump"],
            ["ceph", "cephadm", "get-ssh-config"],
            ["ceph", "config-key", "get", "mgr/cephadm/ssh_user"],
            ["ceph", "log", "last", "100", "debug", "cephadm"],
        ):
            try:
                out, _ = self.shell(args=cmd, timeout=120)
                _diag(f"Upgrade diagnostics '{' '.join(cmd)}':", out)
            except Exception as err:  # noqa
                _diag(f"Upgrade diagnostics '{' '.join(cmd)}' failed: {err}")

        self.log_daemon_logs()

        try:
            for name, host, state in self.get_failed_daemons():
                self.log_failed_daemon(name, host, state)
        except Exception as err:  # noqa
            _diag(f"Upgrade diagnostics: failed daemon lookup failed: {err}")

        self.collect_host_logs()

        try:
            unhealthy = self.get_unhealthy_hosts()
        except Exception as err:  # noqa
            _diag(f"Upgrade diagnostics: host status lookup failed: {err}")
            return

        for host in unhealthy:
            hostname = host.get("hostname")
            _diag(f"Upgrade diagnostics: unhealthy host {host}")
            try:
                out, _ = self.shell(args=["ceph", "cephadm", "check-host", hostname])
                _diag(f"Upgrade diagnostics check-host {hostname}:", out)
            except Exception as err:  # noqa
                _diag(f"Upgrade diagnostics check-host {hostname} failed: {err}")
            self.log_node_snapshot(hostname)

    def monitor_upgrade_status(
        self,
        timeout=3600,
        stall_timeout=600,
        host_check_interval=60,
        failed_daemon_timeout=180,
    ):
        """
        Monitor upgrade status

        Args:
            timeout (int):  Timeout in seconds (default:3600)
            stall_timeout (int):  Seconds without a change in upgrade progress
                                  or message before diagnostics are logged
                                  (default:600). Logged once per stall.
            host_check_interval (int):  Seconds between orchestrator host and
                                        failed daemon checks; a change in the
                                        set of unhealthy hosts is logged, and the
                                        state of a daemon is captured the first
                                        time cephadm reports it failed
                                        (default:60).
            failed_daemon_timeout (int):  Seconds a daemon may stay failed before
                                          the full diagnostics are logged
                                          (default:180).

        """
        interval = 7  # ceph orch down while upgrading mgr daemon BZ2313471
        start_time = datetime.now()
        end_time = start_time + timedelta(seconds=timeout)
        last_state = None
        last_change = start_time
        stall_logged = False
        last_host_check = start_time
        last_unhealthy = None
        failed_watch = {"since": {}, "escalated": False}

        while end_time > datetime.now():
            sleep(interval)
            out = self.upgrade_status()

            if not out["in_progress"]:
                LOG.info("Upgrade Complete...")
                _diag_write("Upgrade Complete...")
                break

            LOG.info("Status : %s" % out)

            state = (out.get("progress"), out.get("message"), out.get("is_paused"))
            now = datetime.now()
            if state != last_state:
                msg = "Upgrade progress changed after %ds: %s" % (
                    (now - start_time).total_seconds(),
                    state,
                )
                LOG.info(msg)
                _diag_write(msg)
                last_state = state
                last_change = now
                stall_logged = False
            elif not stall_logged and (now - last_change) >= timedelta(
                seconds=stall_timeout
            ):
                self.log_upgrade_diagnostics(
                    f"no progress change for {stall_timeout}s at {state}"
                )
                stall_logged = True

            if (now - last_host_check) >= timedelta(seconds=host_check_interval):
                last_host_check = now
                try:
                    unhealthy = sorted(
                        (h.get("hostname"), h.get("status"))
                        for h in self.get_unhealthy_hosts()
                    )
                except Exception as err:  # noqa
                    LOG.warning("Upgrade host status check failed: %s", err)
                else:
                    if unhealthy != last_unhealthy:
                        msg = "Unhealthy hosts changed after %ds: %s" % (
                            (now - start_time).total_seconds(),
                            unhealthy,
                        )
                        LOG.warning(msg)
                        _diag_write(msg)
                        last_unhealthy = unhealthy

                self.watch_failed_daemons(failed_watch, now, failed_daemon_timeout)
        else:
            self.log_upgrade_diagnostics(f"timeout after {timeout}s")
            raise UpgradeFailure("Upgrade did not complete or failed")
