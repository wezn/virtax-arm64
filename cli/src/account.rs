use clap::{Args, Subcommand};
use serde_json::Value;
use virtax_client::Api;
use virtax_cluster_proto::ApiKey;
use virtax_control_api::access::{self as api, me_answer};

use crate::Ran;
use crate::api as here;
use crate::cluster::{INTERRUPTED, interruptible, moment, timestamp};
use crate::completion::{self, Thing};
use crate::cx::Cx;
use crate::failure::Failure;
use crate::json;
use crate::out::{Item, Status, Table, View};
use crate::shown;
use crate::storage::{about, described, matching, named, redescribed};
use crate::words::{self, Describe, Filter, Redescribe};

async fn computer() -> String {
    let named = tokio::process::Command::new("hostname")
        .output()
        .await
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty());
    match named {
        Some(name) => format!("vx on {name}"),
        None => "vx".to_owned(),
    }
}

fn unanswered(what: &str) -> Failure {
    Failure::unavailable(format!("the API answered no {what}"))
}

#[derive(Args)]
pub struct Login {
    #[arg(
        long,
        value_parser = here::name,
        help = "the API's name in DNS, or https:// and the name it has outside the cluster; else VIRTAX_API, else the API signed in to last"
    )]
    api: Option<Api>,
}

impl Login {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let to = match self.api {
            Some(to) => to,
            None => here::api_to_sign_in_to()?,
        };
        let mut unproven = cx.unproven(&to).await?;
        let pairing = unproven
            .access
            .pair(api::PairRequest {
                what: Some(computer().await),
            })
            .await?
            .into_inner();
        cx.out.status(
            Status::Doing,
            &format!("Open {} and approve the code {}", pairing.at, pairing.code),
        );
        cx.out.status(Status::Doing, "Waiting for approval…");
        let request = api::PairedRequest {
            pairing: pairing.pairing,
        };
        let access = unproven.access.clone();
        let Some(paired) = interruptible(crate::again::paired_again(|| {
            let mut asked = access.clone();
            let request = request.clone();
            async move { asked.paired(request).await }
        }))
        .await
        else {
            return Ok(INTERRUPTED);
        };
        let session = paired?;
        let person = session.person.clone().ok_or_else(|| unanswered("person"))?;
        let until = moment(session.until.as_ref()).ok_or_else(|| unanswered("end"))?;
        here::remember(&here::Remembered {
            api: to.to_string(),
            session: here::Session {
                token: session.token,
                person: here::Person {
                    id: person.id.clone(),
                    email: person.email.clone(),
                    name: person.name.clone(),
                },
                until,
            },
        })?;
        let answer = {
            let (api, person, until) = (
                to.to_string(),
                json::of(&person, "virtax.cluster.Person"),
                until.to_string(),
            );
            json::Json::later(
                move || serde_json::json!({ "api": api, "person": person.value(), "until": until }),
            )
        };
        let view = View::Text(format!(
            "Signed in to {to} as {} until {}.",
            person.email,
            shown::when(until)
        ));
        cx.out.answer(answer, view);
        Ok(0)
    }
}

#[derive(Args)]
pub struct Logout {}

impl Logout {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let name = here::api()?;
        let ended = cx
            .control()
            .await?
            .access
            .sign_out(api::SignOutRequest {})
            .await?
            .into_inner();
        let from = here::remembered().map_or_else(|| name.to_string(), |remembered| remembered.api);
        here::forget();
        let answer = serde_json::json!({ "api": from, "signedOut": ended.signed_out });
        cx.out
            .answer(answer, View::Text(format!("Signed out of {from}.")));
        Ok(0)
    }
}

#[derive(Args)]
pub struct Whoami {}

impl Whoami {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let name = here::api()?;
        let me = cx
            .control()
            .await?
            .access
            .me(api::MeRequest {})
            .await?
            .into_inner();
        let answer = {
            let (shaped, api) = (
                json::of(&me, "virtax.control.access.MeAnswer"),
                name.to_string(),
            );
            json::Json::later(move || {
                let mut answer = shaped.value();
                if let Value::Object(fields) = &mut answer {
                    fields.insert("api".to_owned(), api.into());
                }
                answer
            })
        };
        let person = me.person.unwrap_or_default();
        let with = match me.with {
            Some(me_answer::With::Key(key)) => format!("the API key {key}"),
            Some(me_answer::With::Session(_)) | None => "a session".to_owned(),
        };
        let view = View::Item(Item {
            fields: vec![
                ("Email", person.email.into()),
                ("Name", person.name.into()),
                ("Person", person.id.into()),
                ("API", name.to_string().into()),
                ("With", with.into()),
            ],
        });
        cx.out.answer(answer, view);
        Ok(0)
    }
}

fn expires(key: &ApiKey) -> String {
    moment(key.expires.as_ref()).map_or_else(|| "never".to_owned(), shown::when)
}

fn key_item(key: &ApiKey) -> View {
    let mut fields = vec![
        ("ID", key.id.as_str().into()),
        ("Name", named(&key.name)),
        ("Made", moment(key.made.as_ref()).map(shown::when).into()),
        ("Expires", expires(key).into()),
        ("Used", moment(key.used.as_ref()).map(shown::when).into()),
    ];
    fields.extend(about(&key.labels, &key.tags));
    View::Item(Item { fields })
}

fn made_item(made: &api::CreateKeyAnswer) -> View {
    let key = made.key.clone().unwrap_or_default();
    let mut fields = vec![
        ("ID", key.id.as_str().into()),
        ("Secret", made.secret.as_str().into()),
        ("Name", named(&key.name)),
        ("Expires", expires(&key).into()),
    ];
    fields.extend(about(&key.labels, &key.tags));
    View::Item(Item { fields })
}

fn key_table(keys: &[ApiKey]) -> View {
    View::Table(Table {
        headings: vec!["ID", "NAME", "MADE", "EXPIRES", "USED"],
        rows: keys
            .iter()
            .map(|key| {
                vec![
                    key.id.as_str().into(),
                    named(&key.name),
                    moment(key.made.as_ref()).map(shown::when).into(),
                    expires(key).into(),
                    moment(key.used.as_ref()).map(shown::when).into(),
                ]
            })
            .collect(),
        empty: "No API keys.",
    })
}

#[derive(Args)]
pub struct KeyCreate {
    #[command(flatten)]
    describe: Describe,
    #[arg(
        long,
        value_parser = words::time,
        help = "when the key stops working by itself, such as 90d or 2027-01-01T00:00:00Z; never, unless given"
    )]
    expires: Option<jiff::Timestamp>,
}

#[derive(Args)]
pub struct KeyList {
    #[command(flatten)]
    filter: Filter,
}

#[derive(Args)]
pub struct KeyId {
    #[arg(help = "the key", add = completion::thing(Thing::Key))]
    id: String,
}

#[derive(Args)]
pub struct KeyUpdate {
    #[arg(help = "the key", add = completion::thing(Thing::Key))]
    id: String,
    #[command(flatten)]
    redescribe: Redescribe,
}

#[derive(Subcommand)]
pub enum Key {
    #[command(about = "Make an API key for a program to call the API as you")]
    Create(KeyCreate),
    #[command(about = "List your API keys")]
    List(KeyList),
    #[command(about = "Show one of your API keys")]
    Get(KeyId),
    #[command(about = "Change an API key's name, labels or tags")]
    Update(KeyUpdate),
    #[command(about = "Stop an API key from working, from now on")]
    Revoke(KeyId),
}

const SHOWN_ONCE: &str = "the secret is shown this once and cannot be got again; give it to the program as VIRTAX_API_KEY";
const KEY: &str = "virtax.cluster.ApiKey";

impl Key {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let control = &mut cx.control().await?.access;
        match self {
            Self::Create(command) => {
                let request = api::CreateKeyRequest {
                    expires: command.expires.map(timestamp),
                    described: Some(described(command.describe)),
                };
                let made = control.create_key(request).await?.into_inner();
                out.status(Status::Warning, SHOWN_ONCE);
                out.answer(
                    json::of(&made, "virtax.control.access.CreateKeyAnswer"),
                    made_item(&made),
                );
            }
            Self::List(command) => {
                let request = api::ListKeysRequest {
                    matching: Some(matching(command.filter)),
                };
                let answer = control.list_keys(request).await?.into_inner();
                out.answer(
                    json::of(&answer, "virtax.control.access.ListKeysAnswer"),
                    key_table(&answer.keys),
                );
            }
            Self::Get(command) => {
                let request = api::GetKeyRequest { key: command.id };
                let key = control.get_key(request).await?.into_inner();
                out.answer(json::of(&key, KEY), key_item(&key));
            }
            Self::Update(command) => {
                let request = api::UpdateKeyRequest {
                    key: command.id,
                    described: Some(redescribed(command.redescribe)),
                };
                let key = control.update_key(request).await?.into_inner();
                out.answer(json::of(&key, KEY), key_item(&key));
            }
            Self::Revoke(command) => {
                let request = api::RevokeKeyRequest { key: command.id };
                let answer = control.revoke_key(request).await?.into_inner();
                out.answer(
                    json::of(&answer, "virtax.control.access.RevokeKeyAnswer"),
                    View::Text(format!("Revoked the API key {}.", answer.revoked)),
                );
            }
        }
        Ok(0)
    }
}
