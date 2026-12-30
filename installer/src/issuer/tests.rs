use super::*;

fn spec_with(issuer: Option<&str>) -> ClusterSpec {
    let text = include_str!("../../single-node.example.toml").to_owned()
        + &issuer.map_or(String::new(), |issuer| {
            format!(
                "\n[cluster.sign_in]\nissuer = \"{issuer}\"\nclient = \"virtax\"\nconsole = \"https://console.cluster.lan\"\n"
            )
        });
    ClusterSpec::parse(&text).expect("the file")
}

/// An issuer is reached as control reaches one: over https to a host, or over
/// plain http to the host itself.
#[test]
fn an_issuer_is_taken_over_https_or_plain_http_to_the_host_itself() {
    for fine in [
        "https://accounts.google.com",
        "https://sso.example.com/realms/virtax",
        "http://localhost:8080/realms/virtax",
        "http://LOCALHOST./realms/virtax",
        "http://127.0.0.1:8080",
        "http://[::1]:8080",
    ] {
        assert!(reached_safely(fine), "{fine}");
    }
    for refused in [
        "http://sso.example.com/realms/virtax",
        "http://10.0.0.5:8080",
        "ftp://sso.example.com",
        "sso.example.com",
        "",
    ] {
        assert!(!reached_safely(refused), "{refused}");
    }
}

/// A file whose issuer control does not reach safely is refused, in control's
/// words, unless a control node runs with that very issuer already: then it is
/// warned, since control starts and signs nobody in through it.
#[test]
fn an_issuer_not_over_https_is_refused_unless_control_runs_with_it_already() {
    let plain = "http://sso.example.com/realms/virtax";
    let spec = spec_with(Some(plain));
    assert_eq!(
        judged(&spec, &[None, None]),
        Judged::Refused(format!(
            "[cluster.sign_in] issuer {plain}: the configured issuer is not reached over https: sign-in through it is refused; give an issuer reached over https, or plain http to the control node's own host (localhost)"
        ))
    );
    assert!(
        matches!(
            judged(&spec, &[Some("http://other.example.com".to_owned())]),
            Judged::Refused(_)
        ),
        "a control node that runs with another issuer is no upgrade of this one"
    );
    assert_eq!(
        judged(&spec, &[None, Some(plain.to_owned())]),
        Judged::Warned(format!(
            "[cluster.sign_in] issuer {plain}: the configured issuer is not reached over https: sign-in through it is refused; control runs with it already, signs nobody in through it and says so, and API keys work: give an issuer reached over https"
        ))
    );
    assert_eq!(
        judged(&spec_with(Some("https://sso.example.com")), &[]),
        Judged::Fine
    );
    assert_eq!(judged(&spec_with(None), &[]), Judged::Fine);
}

/// The words are control's own.
#[test]
fn the_refusal_s_words_are_control_s() {
    let control = include_str!("../../../control/bin/src/signing.rs");
    assert!(control.contains(&format!("\"{NOT_HTTPS}\"")));
}

/// The look reads the issuer of the configuration the installer renders for a
/// control node, and nothing from a configuration without one.
#[cfg_attr(
    windows,
    ignore = "a Linux host's own script, run here by sh against stand-ins for its commands"
)]
#[test]
fn the_look_says_the_issuer_a_control_node_runs_with() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let file = directory.path().join("control.toml");
    let look = |text: &str| {
        std::fs::write(&file, text).expect("the configuration");
        let script =
            INSTALLED_LOOK.replace("/etc/virtax/control.toml", &file.display().to_string());
        let output = std::process::Command::new("sh")
            .arg("-c")
            .arg(script)
            .output()
            .expect("sh runs");
        installed(&String::from_utf8_lossy(&output.stdout))
    };
    let rendered = toml::to_string_pretty(&toml::toml! {
        [common]
        dead_after = 30
        [common.sign_in]
        client = "virtax"
        issuer = "http://sso.example.com/realms/virtax"
        console = "https://console.example.com"
        [own]
        name = "ctl-0"
    })
    .expect("a configuration");
    assert_eq!(
        look(&rendered).as_deref(),
        Some("http://sso.example.com/realms/virtax")
    );
    assert_eq!(
        look("[common]\ndead_after = 30\n[own]\nissuer = \"x\"\n"),
        None
    );
    assert_eq!(look("").as_deref(), None);
}
