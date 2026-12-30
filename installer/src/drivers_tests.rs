//! A worker's kernel is refused before anything on its host is changed when it
//! lacks a driver the worker uses, each named with what the worker does with
//! it: a driver is had when the kernel is built with it, or when modinfo finds
//! a module of that name for the kernel (one DKMS built included); a module the
//! kernel would load whose file is not there is not had. An ingress node's
//! kernel is asked, in the same words, for what the cluster's own network
//! needs on its host; a control node's is never asked.

use std::process::Command;

use tempfile::TempDir;

/// The lines of a kernel's configuration that build in everything a worker
/// uses of it, an endpoint's too.
pub(crate) const A_WORKER_S_KERNEL: &str = "CONFIG_DUMMY=y\nCONFIG_GENEVE=y\nCONFIG_TUN=y\nCONFIG_VHOST_NET=y\nCONFIG_NF_TABLES=y\nCONFIG_NFT_NAT=y\nCONFIG_NFT_MASQ=y\nCONFIG_NFT_SOCKET=y\nCONFIG_NF_SOCKET_IPV4=y\nCONFIG_VXLAN=y\nCONFIG_NFT_FIB_INET=y\nCONFIG_NF_TABLES_IPV4=y\nCONFIG_NF_TABLES_INET=y\nCONFIG_VETH=y\nCONFIG_BPF_SYSCALL=y\nCONFIG_NET_XGRESS=y\nCONFIG_NF_CT_NETLINK=y\n";

const RUNNING: &str = "6.18.0-boxd5";

/// A host whose worker has an endpoint in a fabric, or is a single node's.
#[derive(Clone, Copy, Default)]
struct Has {
    fabric: bool,
    single: bool,
}

const WORKER: Has = Has {
    fabric: false,
    single: false,
};

/// What `worker_drivers` says of a kernel whose configuration in /boot is
/// `config` (none at all when `None`), for whose release modinfo finds the
/// modules `found`, on a host that `has`: whether it passed, what it said, and
/// how modinfo was asked.
fn judged(config: Option<&str>, found: &[&str], has: Has) -> (bool, String, String) {
    judged_with(None, config, found, has)
}

/// As [`judged`], with the kernel's build directory's configuration `built`.
fn judged_with(
    built: Option<&str>,
    config: Option<&str>,
    found: &[&str],
    has: Has,
) -> (bool, String, String) {
    let dir = TempDir::new().expect("a directory");
    let file = dir.path().join("config");
    if let Some(config) = config {
        std::fs::write(&file, config).expect("the kernel's configuration");
    }
    let auto = dir.path().join("auto.conf");
    if let Some(built) = built {
        std::fs::write(&auto, built).expect("the build directory's configuration");
    }
    let asked = dir.path().join("asked");
    let modinfo = dir.path().join("modinfo");
    crate::stubs::executable(
        &modinfo,
        &format!(
            "#!/bin/sh\necho \"$*\" >> {}\ncase \"$3\" in\n{}) exit 0 ;;\nesac\necho \"modinfo: ERROR: Module $3 not found.\" >&2\nexit 1\n",
            asked.display(),
            if found.is_empty() {
                "-".to_owned()
            } else {
                found.join("|")
            }
        ),
    );
    let function = ["drivers_lacked", "worker_drivers"]
        .iter()
        .map(|name| {
            crate::up::install_node_function(name)
                .unwrap_or_else(|| panic!("install-node.sh's {name}"))
        })
        .collect::<String>()
        .replace(
            "/lib/modules/$running/build/include/config/auto.conf",
            &auto.display().to_string(),
        )
        .replace("/boot/config-$running", &file.display().to_string())
        .replace("/sbin/modinfo", &modinfo.display().to_string());
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\n{function}worker_drivers {RUNNING} {} {}",
            if has.fabric { "1" } else { "''" },
            if has.single { "1" } else { "''" }
        ))
        .output()
        .expect("sh runs");
    let said = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stderr).trim(),
        String::from_utf8_lossy(&output.stdout).trim()
    );
    (
        output.status.success(),
        said.trim().to_owned(),
        std::fs::read_to_string(&asked).unwrap_or_default(),
    )
}

fn without(symbols: &[&str]) -> String {
    A_WORKER_S_KERNEL
        .lines()
        .map(|line| {
            match symbols
                .iter()
                .find(|symbol| line.starts_with(&format!("CONFIG_{symbol}=")))
            {
                Some(symbol) => format!("# CONFIG_{symbol} is not set\n"),
                None => format!("{line}\n"),
            }
        })
        .collect()
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_kernel_with_everything_a_worker_uses_built_in_passes_without_a_word() {
    for has in [
        WORKER,
        Has {
            fabric: true,
            single: true,
        },
    ] {
        let (passed, said, asked) = judged(Some(A_WORKER_S_KERNEL), &[], has);
        assert!(passed && said.is_empty(), "{said}");
        assert_eq!(
            asked, "",
            "a driver built in is never looked for as a module"
        );
    }
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_kernel_of_the_report_is_refused_naming_dummy_and_vhost_net_and_nothing_else() {
    let (passed, said, asked) = judged(Some(&without(&["DUMMY", "VHOST_NET"])), &[], WORKER);
    assert!(!passed);
    assert_eq!(
        said,
        "this host runs kernel 6.18.0-boxd5, which a worker cannot run on: it lacks the kernel's dummy driver, for the device its machines' gateway is on, which this kernel is built without (CONFIG_DUMMY) and no module of which is installed for it; the kernel's vhost_net driver, for the kernel's side of a machine's network card, which this kernel is built without (CONFIG_VHOST_NET) and no module of which is installed for it (a distribution's generic kernel has them all; a driver this kernel is built without may be added as a module DKMS builds for it)"
    );
    assert_eq!(
        asked, "-k 6.18.0-boxd5 dummy\n-k 6.18.0-boxd5 vhost_net\n",
        "modinfo is asked of the running kernel, by the module's name"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_driver_the_kernel_is_built_without_is_had_when_dkms_built_a_module_of_it() {
    let (passed, said, _) = judged(
        Some(&without(&["DUMMY", "VHOST_NET"])),
        &["dummy", "vhost_net"],
        WORKER,
    );
    assert!(passed && said.is_empty(), "{said}");
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_module_is_had_when_its_file_is_there_and_lacked_when_it_is_not() {
    let modular = A_WORKER_S_KERNEL
        .replace("CONFIG_GENEVE=y", "CONFIG_GENEVE=m")
        .replace("CONFIG_NFT_MASQ=y", "CONFIG_NFT_MASQ=m");
    let (passed, said, _) = judged(Some(&modular), &["geneve", "nft_masq"], WORKER);
    assert!(passed && said.is_empty(), "{said}");
    let (passed, said, _) = judged(Some(&modular), &["geneve"], WORKER);
    assert!(!passed);
    assert!(
        said.contains("it lacks the kernel's nft_masq driver, for the machines' way out, which this kernel is built to load as a module whose file is not installed for it (CONFIG_NFT_MASQ=m, and modinfo finds no nft_masq) ("),
        "{said}"
    );
    assert!(!said.contains("geneve"), "{said}");
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn what_only_an_endpoint_uses_is_asked_of_a_worker_with_one_alone() {
    let config = without(&["VXLAN", "NFT_FIB_INET", "NF_TABLES_INET"]);
    let (passed, said, _) = judged(Some(&config), &[], WORKER);
    assert!(passed && said.is_empty(), "{said}");
    let fabric = Has {
        fabric: true,
        single: false,
    };
    let (passed, said, _) = judged(Some(&config), &[], fabric);
    assert!(!passed);
    assert!(
        said.contains("the kernel's vxlan driver, for the tunnel to the fabric,")
            && said.contains("the kernel's nft_fib_inet driver, for the fabric's boundary,")
            && said.contains(
                "a kernel built with CONFIG_NF_TABLES_INET, for the fabric's boundary, a table of nftables' inet family"
            ),
        "{said}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_bpf_programs_and_their_links_are_the_kernel_s_own_or_not_at_all() {
    let (passed, said, asked) = judged(
        Some(&without(&["BPF_SYSCALL", "NET_XGRESS"])),
        &["-"],
        WORKER,
    );
    assert!(!passed);
    assert!(
        said.contains("it lacks a kernel built with CONFIG_BPF_SYSCALL, for the BPF programs of the worker's network; a kernel built with CONFIG_NET_XGRESS, for tc's links (tcx) the worker's programs are attached by ("),
        "{said}"
    );
    assert_eq!(asked, "", "no module is looked for: neither can be one");
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn with_no_configuration_to_read_nothing_is_said_here_as_the_module_s_check_refuses_the_host() {
    let (passed, said, asked) = judged(
        None,
        &[],
        Has {
            fabric: true,
            single: true,
        },
    );
    assert!(passed && said.is_empty() && asked.is_empty(), "{said}");
}

#[test]
fn a_worker_s_preflight_asks_for_its_drivers_and_a_control_node_s_for_none() {
    let worker = crate::up::kernel_check("r2", true, false, false);
    assert!(worker.contains(
        "worker_drivers \"$running\" \"\" \"\" || lacks=1\nmodule_buildable \"$running\" || lacks=1\n"
    ));
    assert!(
        crate::up::kernel_check("r2", true, true, false)
            .contains("worker_drivers \"$running\" \"1\" \"\" || lacks=1")
    );
    let control = crate::up::host_check("r2", &[]) + &crate::up::packages_check("control");
    assert!(
        !control.contains("_drivers") && !control.contains("modinfo"),
        "{control}"
    );
}

#[test]
fn an_ingress_node_s_preflight_asks_its_kernel_for_the_cluster_s_network_alone() {
    let check = crate::up::ingress_kernel_check(false);
    assert!(
        crate::up::ingress_kernel_check(true)
            .ends_with("ingress_drivers \"$(uname -r)\" \"1\" || exit 1\n")
    );
    assert!(
        check.starts_with("drivers_lacked() {") && check.contains("\ningress_drivers() {"),
        "{check}"
    );
    assert!(
        check.ends_with("ingress_drivers \"$(uname -r)\" \"\" || exit 1\n"),
        "{check}"
    );
    assert!(
        !check.contains("worker_drivers") && !check.contains("module_buildable"),
        "{check}"
    );
}

/// What `ingress_drivers` says of a kernel whose configuration in /boot is
/// `config`, for whose release modinfo finds the modules `found`: whether it
/// passed, and what it said.
fn ingress_judged(config: &str, found: &[&str]) -> (bool, String) {
    ingress_judged_with(Some(config), found, false)
}

/// As [`ingress_judged`], with no configuration at all when `config` is
/// `None`, for an ingress node given an edge card when `edge`.
fn ingress_judged_with(config: Option<&str>, found: &[&str], edge: bool) -> (bool, String) {
    let dir = TempDir::new().expect("a directory");
    let file = dir.path().join("config");
    if let Some(config) = config {
        std::fs::write(&file, config).expect("the kernel's configuration");
    }
    let modinfo = dir.path().join("modinfo");
    crate::stubs::executable(
        &modinfo,
        &format!(
            "#!/bin/sh\ncase \"$3\" in\n{}) exit 0 ;;\nesac\nexit 1\n",
            if found.is_empty() {
                "-".to_owned()
            } else {
                found.join("|")
            }
        ),
    );
    let functions = ["drivers_lacked", "ingress_drivers"]
        .iter()
        .map(|name| {
            crate::up::install_node_function(name)
                .unwrap_or_else(|| panic!("install-node.sh's {name}"))
        })
        .collect::<String>()
        .replace(
            "/lib/modules/$running/build/include/config/auto.conf",
            &dir.path().join("none").display().to_string(),
        )
        .replace("/boot/config-$running", &file.display().to_string())
        .replace("/sbin/modinfo", &modinfo.display().to_string());
    let output = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "set -eu\n{functions}ingress_drivers {RUNNING} {}",
            if edge { "1" } else { "''" }
        ))
        .output()
        .expect("sh runs");
    let said = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stderr).trim(),
        String::from_utf8_lossy(&output.stdout).trim()
    );
    (output.status.success(), said.trim().to_owned())
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn an_ingress_node_s_kernel_is_refused_naming_what_its_network_lacks_in_the_worker_s_words() {
    let (passed, said) = ingress_judged(A_WORKER_S_KERNEL, &[]);
    assert!(passed && said.is_empty(), "{said}");
    let modular = A_WORKER_S_KERNEL.replace("CONFIG_GENEVE=y", "CONFIG_GENEVE=m");
    let (passed, said) = ingress_judged(&modular, &["geneve"]);
    assert!(passed && said.is_empty(), "a module of it is had: {said}");
    let (passed, said) = ingress_judged(
        &without(&["DUMMY"]).replace("CONFIG_GENEVE=y", "CONFIG_GENEVE=m"),
        &[],
    );
    assert!(!passed);
    assert_eq!(
        said,
        "this host runs kernel 6.18.0-boxd5, which an ingress node cannot run on: it lacks the kernel's dummy driver, for the device the cluster's network answers from on its host, which this kernel is built without (CONFIG_DUMMY) and no module of which is installed for it; the kernel's geneve driver, for the tunnel to the workers, which this kernel is built to load as a module whose file is not installed for it (CONFIG_GENEVE=m, and modinfo finds no geneve) (a distribution's generic kernel has them all; a driver this kernel is built without may be added as a module DKMS builds for it)"
    );
    let (passed, said) = ingress_judged(&without(&["BPF_SYSCALL", "NET_XGRESS"]), &["-"]);
    assert!(!passed);
    assert!(
        said.contains("it lacks a kernel built with CONFIG_BPF_SYSCALL, for the BPF programs of the cluster's network; a kernel built with CONFIG_NET_XGRESS, for tc's links (tcx) its programs are attached by ("),
        "{said}"
    );
    let (passed, said) = ingress_judged(
        &without(&[
            "TUN",
            "VHOST_NET",
            "NF_TABLES",
            "NFT_NAT",
            "NFT_MASQ",
            "NFT_SOCKET",
            "NF_SOCKET_IPV4",
            "NF_TABLES_IPV4",
            "VXLAN",
            "NFT_FIB_INET",
            "NF_TABLES_INET",
            "VETH",
        ]),
        &[],
    );
    assert!(
        passed && said.is_empty(),
        "what a worker alone uses is not asked of an ingress node: {said}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn nftables_ip_family_is_asked_of_every_worker_and_veth_of_a_single_node_s_host_alone() {
    let (passed, said, _) = judged(Some(&without(&["NF_TABLES_IPV4"])), &[], WORKER);
    assert!(!passed);
    assert!(
        said.contains(
            "it lacks a kernel built with CONFIG_NF_TABLES_IPV4, for the machines' way out, a table of nftables' ip family ("
        ),
        "{said}"
    );
    let config = without(&["VETH"]);
    let (passed, said, _) = judged(Some(&config), &[], WORKER);
    assert!(
        passed && said.is_empty(),
        "a worker alone makes no veth: {said}"
    );
    let single = Has {
        fabric: false,
        single: true,
    };
    let (passed, said, _) = judged(Some(&config), &[], single);
    assert!(!passed);
    assert!(
        said.contains(
            "the kernel's veth driver, for the single node's way between the host and its ingress node, which this kernel is built without (CONFIG_VETH)"
        ),
        "{said}"
    );
    assert!(
        judged(Some(&config), &["veth"], single).0,
        "a module of it is had"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_kernel_s_build_directory_s_configuration_is_read_before_the_one_in_boot() {
    let lacking = without(&["DUMMY"]);
    let (passed, said, _) = judged_with(Some(A_WORKER_S_KERNEL), Some(&lacking), &[], WORKER);
    assert!(
        passed && said.is_empty(),
        "the build directory's says dummy is built in: {said}"
    );
    let (passed, said, _) = judged_with(Some(&lacking), Some(A_WORKER_S_KERNEL), &[], WORKER);
    assert!(!passed && said.contains("(CONFIG_DUMMY)"), "{said}");
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_kernel_without_the_socket_match_is_warned_of_and_never_refused() {
    for (symbol, driver) in [
        ("NFT_SOCKET", "nft_socket"),
        ("NF_SOCKET_IPV4", "nf_socket_ipv4"),
    ] {
        let config = without(&[symbol]);
        let (passed, said, _) = judged(Some(&config), &[], WORKER);
        assert!(passed, "an install or an upgrade goes on: {said}");
        assert_eq!(
            said,
            format!(
                "warning: kernel {RUNNING} has no {driver} (CONFIG_{symbol}): the worker runs without the rule that keeps its host from answering a machine's connection to the outside, so the host may answer one with a reset after a boot"
            )
        );
        let (passed, said, _) = judged(Some(&config), &[driver], WORKER);
        assert!(
            passed && said.is_empty(),
            "a module of {driver} is had: {said}"
        );
    }
    let (passed, said, _) = judged(
        Some(&without(&["NFT_SOCKET", "NF_SOCKET_IPV4"])),
        &[],
        WORKER,
    );
    assert!(passed);
    assert!(
        said.contains(
            "has no nft_socket (CONFIG_NFT_SOCKET), nf_socket_ipv4 (CONFIG_NF_SOCKET_IPV4): "
        ),
        "{said}"
    );
    let (passed, said, _) = judged(Some(&without(&["NFT_SOCKET", "DUMMY"])), &[], WORKER);
    assert!(
        !passed,
        "what is needed is still refused, and the warning said beside it: {said}"
    );
    assert!(
        said.contains("warning: kernel") && said.contains("CONFIG_DUMMY"),
        "{said}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn an_ingress_node_s_kernel_with_no_configuration_to_read_is_warned_of_and_taken() {
    for edge in [false, true] {
        let (passed, said) = ingress_judged_with(None, &[], edge);
        assert!(passed, "{said}");
        assert_eq!(
            said,
            format!(
                "warning: kernel {RUNNING}'s configuration is not on the host: the drivers the cluster's network needs (dummy, geneve, BPF, tcx) are not checked; the ingress node says at its start which it lacks"
            )
        );
    }
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn an_ingress_node_with_an_edge_card_is_warned_of_a_kernel_without_the_socket_match_and_taken() {
    let config = without(&["NFT_SOCKET", "NF_SOCKET_IPV4"]);
    let (passed, said) = ingress_judged_with(Some(&config), &[], false);
    assert!(
        passed && said.is_empty(),
        "without an edge card nothing is asked of it: {said}"
    );
    let (passed, said) = ingress_judged_with(Some(&config), &[], true);
    assert!(passed, "{said}");
    assert_eq!(
        said,
        format!(
            "warning: kernel {RUNNING} has no nft_socket (CONFIG_NFT_SOCKET), nf_socket_ipv4 (CONFIG_NF_SOCKET_IPV4): the ingress node runs without the rule that keeps its host from answering a caller's segment for a public port before its programs carry it"
        )
    );
    assert!(
        ingress_judged_with(Some(&config), &["nft_socket", "nf_socket_ipv4"], true)
            .1
            .is_empty(),
        "modules of them are had"
    );
    let (passed, said) = ingress_judged_with(Some(&without(&["NFT_SOCKET", "GENEVE"])), &[], true);
    assert!(
        !passed && said.contains("warning: kernel") && said.contains("(CONFIG_GENEVE)"),
        "{said}"
    );
}

#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn a_worker_s_kernel_without_conntrack_s_netlink_is_refused_naming_it() {
    let (passed, said, _) = judged(Some(&without(&["NF_CT_NETLINK"])), &[], WORKER);
    assert!(!passed);
    assert!(
        said.contains("the kernel's nf_conntrack_netlink driver, for forgetting the host's tracking of a machine's connections when its address goes to another machine, which this kernel is built without (CONFIG_NF_CT_NETLINK)"),
        "{said}"
    );
    let modular = A_WORKER_S_KERNEL.replace("CONFIG_NF_CT_NETLINK=y", "CONFIG_NF_CT_NETLINK=m");
    assert!(
        judged(Some(&modular), &["nf_conntrack_netlink"], WORKER).0,
        "a module of it is had"
    );
}
