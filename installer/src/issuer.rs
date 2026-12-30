//! A cluster file's sign-in issuer, held to what control holds it to: reached
//! over https, or over plain http on the control node's own host's loopback.

use crate::spec::ClusterSpec;

/// Control's words for an issuer it does not reach over https.
pub(crate) const NOT_HTTPS: &str =
    "the configured issuer is not reached over https: sign-in through it is refused";

/// The file's `[cluster.sign_in]` issuer, when it names one.
pub(crate) fn issuer(spec: &ClusterSpec) -> Option<&str> {
    spec.cluster
        .sign_in
        .as_ref()
        .and_then(|table| table.get("issuer"))
        .and_then(toml::Value::as_str)
}

/// Whether control reaches `at` safely: over https to a host, or over plain
/// http to a loopback address or `localhost`, where nothing is between.
pub(crate) fn reached_safely(at: &str) -> bool {
    let Ok(at) = reqwest::Url::parse(at) else {
        return false;
    };
    match at.scheme() {
        "https" => at.host().is_some(),
        "http" => match at.host() {
            Some(url::Host::Ipv4(address)) => address.is_loopback(),
            Some(url::Host::Ipv6(address)) => address.is_loopback(),
            Some(url::Host::Domain(name)) => {
                name.trim_end_matches('.').eq_ignore_ascii_case("localhost")
            }
            None => false,
        },
        _ => false,
    }
}

/// What the preflight says of the file's issuer: a refusal, or a warning when
/// a control node runs with that very issuer already (`installed`, the issuer
/// each control node's configuration names), since control then starts, signs
/// nobody in through it and says so. Nothing for a file without one, or with
/// one control reaches safely.
pub(crate) fn judged(spec: &ClusterSpec, installed: &[Option<String>]) -> Judged {
    let Some(issuer) = issuer(spec).filter(|issuer| !reached_safely(issuer)) else {
        return Judged::Fine;
    };
    match installed.iter().flatten().any(|had| had == issuer) {
        true => Judged::Warned(format!(
            "[cluster.sign_in] issuer {issuer}: {NOT_HTTPS}; control runs with it already, signs nobody in through it and says so, and API keys work: give an issuer reached over https"
        )),
        false => Judged::Refused(format!(
            "[cluster.sign_in] issuer {issuer}: {NOT_HTTPS}; give an issuer reached over https, or plain http to the control node's own host (localhost)"
        )),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Judged {
    Fine,
    Warned(String),
    Refused(String),
}

/// The line a control node's look ends with: the issuer its installed
/// configuration names, as `installed-issuer ISSUER` (empty when none).
pub(crate) const INSTALLED_LOOK: &str = r#"echo "installed-issuer $(awk '/^\[/ { in_sign_in = ($0 == "[common.sign_in]") } in_sign_in && /^issuer *=/ { sub(/^issuer *= *"/, ""); sub(/"[[:space:]]*$/, ""); print; exit }' /etc/virtax/control.toml 2>/dev/null)"
"#;

/// The issuer a control node's look said it runs with, if any.
pub(crate) fn installed(said: &str) -> Option<String> {
    said.lines()
        .find_map(|line| line.strip_prefix("installed-issuer "))
        .map(str::trim)
        .filter(|issuer| !issuer.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests;
