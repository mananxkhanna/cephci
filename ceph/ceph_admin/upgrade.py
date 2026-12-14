"""Module that interfaces with ceph orch upgrade CLI."""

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

    def log_node_snapshot(self: OrchProtocol, hostname: str):
        """
        Log SSH/system state taken directly on a node the orchestrator reports
        as unhealthy. Every command is best effort.

        Args:
            hostname (str): Hostname of the node, as known to the orchestrator.
        """
        node = self.cluster.get_node_by_hostname(hostname)
        if node is None:
            LOG.warning("Node snapshot: no harness node found for '%s'", hostname)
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
            try:
                out, err = node.exec_command(
                    sudo=True, cmd=cmd, check_ec=False, timeout=60
                )
                LOG.warning(
                    "Node snapshot %s '%s':\n%s\n%s", hostname, cmd, out, err or ""
                )
            except Exception as err:  # noqa
                LOG.warning("Node snapshot %s '%s' failed: %s", hostname, cmd, err)

    def log_daemon_logs(
        self: OrchProtocol, daemon_types=("mgr", "mon"), lines: int = 200
    ):
        """
        Log the recent journal and log-file tail of the given daemon types,
        read directly on each daemon's host. Every command is best effort.

        Args:
            daemon_types (tuple): Daemon types to collect (default: mgr, mon).
            lines (int): Number of trailing lines to log per source.
        """
        for daemon_type in daemon_types:
            try:
                cmd = ["ceph", "orch", "ps", "--daemon_type", daemon_type]
                out, _ = self.shell(args=cmd + ["-f", "json"], timeout=120)
                daemons = loads(out)
            except Exception as err:  # noqa
                LOG.warning("Daemon logs: '%s' lookup failed: %s", daemon_type, err)
                continue

            for daemon in daemons:
                unit = daemon.get("systemd_unit")
                hostname = daemon.get("hostname")
                name = daemon.get("daemon_name")
                node = self.cluster.get_node_by_hostname(hostname)
                if not (unit and name and node):
                    LOG.warning("Daemon logs: cannot resolve %s", daemon)
                    continue

                fsid = unit[len("ceph-") : unit.index("@")]
                for cmd in (
                    f"journalctl -u {unit} --since '-60min' --no-pager | tail -n {lines}",
                    f"tail -n {lines} /var/log/ceph/{fsid}/ceph-{name}.log",
                ):
                    try:
                        out, err = node.exec_command(
                            sudo=True, cmd=cmd, check_ec=False, timeout=120
                        )
                        LOG.warning(
                            "Daemon logs %s on %s '%s':\n%s\n%s",
                            name,
                            hostname,
                            cmd,
                            out,
                            err or "",
                        )
                    except Exception as err:  # noqa
                        LOG.warning(
                            "Daemon logs %s on %s '%s' failed: %s",
                            name,
                            hostname,
                            cmd,
                            err,
                        )

    def log_upgrade_diagnostics(self: OrchProtocol, reason: str):
        """
        Log cluster state useful for triaging a stalled upgrade.

        Every command is best effort; a failure is logged and skipped.

        Args:
            reason (str): Why the diagnostics are being collected.
        """
        LOG.warning("Upgrade diagnostics (%s)", reason)
        for cmd in (
            ["ceph", "health", "detail"],
            ["ceph", "orch", "host", "ls", "--detail"],
            ["ceph", "orch", "ps"],
            ["ceph", "versions"],
            ["ceph", "orch", "upgrade", "status", "-f", "json"],
            ["ceph", "mgr", "dump"],
            ["ceph", "cephadm", "get-ssh-config"],
            ["ceph", "config-key", "get", "mgr/cephadm/ssh_user"],
            ["ceph", "log", "last", "100", "debug", "cephadm"],
        ):
            try:
                out, _ = self.shell(args=cmd, timeout=120)
                LOG.warning("Upgrade diagnostics '%s':\n%s", " ".join(cmd), out)
            except Exception as err:  # noqa
                LOG.warning("Upgrade diagnostics '%s' failed: %s", " ".join(cmd), err)

        self.log_daemon_logs()

        try:
            unhealthy = self.get_unhealthy_hosts()
        except Exception as err:  # noqa
            LOG.warning("Upgrade diagnostics: host status lookup failed: %s", err)
            return

        for host in unhealthy:
            hostname = host.get("hostname")
            LOG.warning("Upgrade diagnostics: unhealthy host %s", host)
            try:
                out, _ = self.shell(args=["ceph", "cephadm", "check-host", hostname])
                LOG.warning("Upgrade diagnostics check-host %s:\n%s", hostname, out)
            except Exception as err:  # noqa
                LOG.warning(
                    "Upgrade diagnostics check-host %s failed: %s", hostname, err
                )
            self.log_node_snapshot(hostname)

    def monitor_upgrade_status(
        self, timeout=3600, stall_timeout=600, host_check_interval=60
    ):
        """
        Monitor upgrade status

        Args:
            timeout (int):  Timeout in seconds (default:3600)
            stall_timeout (int):  Seconds without a change in upgrade progress
                                  or message before diagnostics are logged
                                  (default:600). Logged once per stall.
            host_check_interval (int):  Seconds between orchestrator host status
                                        checks; a change in the set of unhealthy
                                        hosts is logged (default:60).

        """
        interval = 7  # ceph orch down while upgrading mgr daemon BZ2313471
        start_time = datetime.now()
        end_time = start_time + timedelta(seconds=timeout)
        last_state = None
        last_change = start_time
        stall_logged = False
        last_host_check = start_time
        last_unhealthy = None

        while end_time > datetime.now():
            sleep(interval)
            out = self.upgrade_status()

            if not out["in_progress"]:
                LOG.info("Upgrade Complete...")
                break

            LOG.info("Status : %s" % out)

            state = (out.get("progress"), out.get("message"), out.get("is_paused"))
            now = datetime.now()
            if state != last_state:
                LOG.info(
                    "Upgrade progress changed after %ds: %s",
                    (now - start_time).total_seconds(),
                    state,
                )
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
                        LOG.warning(
                            "Unhealthy hosts changed after %ds: %s",
                            (now - start_time).total_seconds(),
                            unhealthy,
                        )
                        last_unhealthy = unhealthy
        else:
            self.log_upgrade_diagnostics(f"timeout after {timeout}s")
            raise UpgradeFailure("Upgrade did not complete or failed")
