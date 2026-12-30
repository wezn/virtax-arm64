fn main() -> Result<(), Box<dyn std::error::Error>> {
    let roots: &[&str] = if std::path::Path::new("proto").is_dir() {
        &["proto"]
    } else {
        &["../proto", "../../machine/proto"]
    };
    for root in roots {
        println!("cargo::rerun-if-changed={root}");
    }
    let mut files = protox::compile(
        [
            "virtax/cluster/cluster.proto",
            "virtax/cluster/ingress.proto",
            "virtax/cluster/services.proto",
            "virtax/cluster/hosted.proto",
            "virtax/cluster/access.proto",
            "virtax/cluster/storage.proto",
            "virtax/cluster/replica.proto",
            "virtax/cluster/nodes.proto",
            "virtax/cluster/changes.proto",
        ],
        roots,
    )?;
    methods(&files)?;
    no_state_field(&files)?;
    state_fields(&files)?;
    held(&files)?;
    held_out(&mut files);
    tonic_prost_build::configure()
        .field_attribute(
            "virtax.cluster.State.segments",
            "#[deprecated(note = \"the pool's places are read through virtax_cluster::state::State::segments and written only by apply::pool\")]",
        )
        .generate_default_stubs(true)
        .extern_path(".virtax.machine", "::virtax_machine::proto")
        .compile_fds(files)?;
    Ok(())
}

/// The agreed state's fields that are kinds held as tables in
/// `virtax_cluster::state`: they keep their numbers on the wire (the state's
/// one encoder and decoder write and read them there), but the Rust type of
/// the agreed state has no field for them, so nothing outside the tables can
/// read or write them in any build. A kind's pull request adds its field on
/// a line of its own, in the order the agreed state declares its fields.
#[rustfmt::skip]
const HELD: &[&str] = &[
    "members",
    "machines",
    "networks",
    "disks",
    "points",
    "ranges",
    "ports",
    "gateways",
    "hosts",
    "zones",
    "certificates",
    "own_names",
    "stores",
    "keys",
    "challenges",
    "accounts",
    "volumes",
    "segments",
    "layers",
    "taken",
    "regions",
    "sessions",
    "people",
    "attempts",
    "pairings",
    "making",
    "images",
    "listeners",
    "control_builds",
    "reported",
    "carried",
    "point_on",
    "credentials",
    "pools",
    "pool_sizes",
    "called_off",
    "asked_on",
    "control_applies",
    "members_taken",
    "counted",
    "networks_taken",
    "ports_taken",
    "gateways_taken",
    "machines_taken",
    "hosts_taken",
    "zones_taken",
    "certificates_taken",
    "stores_taken",
    "keys_taken",
    "credentials_taken",
    "points_taken",
    "disks_taken",
    "pins_held",
    "waiting_said",
];

/// Writes `HELD` out for the crate to name, after checking each is a field
/// of the agreed state.
fn held(files: &protox::prost_reflect::prost_types::FileDescriptorSet) -> std::io::Result<()> {
    let state = files
        .file
        .iter()
        .filter(|file| file.package() == "virtax.cluster")
        .flat_map(|file| file.message_type.iter())
        .find(|message| message.name() == "State")
        .ok_or_else(|| std::io::Error::other("no virtax.cluster.State"))?;
    if let Some(missing) = HELD
        .iter()
        .find(|held| !state.field.iter().any(|field| field.name() == **held))
    {
        return Err(std::io::Error::other(format!(
            "{missing} is held as a table but is no field of virtax.cluster.State"
        )));
    }
    let list: String = HELD.iter().map(|held| format!("{held:?}, ")).collect();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    std::fs::write(out.join("held.rs"), format!("&[{list}]"))?;
    let repeated = protox::prost_reflect::prost_types::field_descriptor_proto::Label::Repeated;
    let rest: String = state
        .field
        .iter()
        .filter(|field| field.label() == repeated && !HELD.contains(&field.name()))
        .map(|field| format!("{:?}, ", field.name()))
        .collect();
    std::fs::write(out.join("lists_in_the_rest.rs"), format!("&[{rest}]"))
}

fn held_out(files: &mut protox::prost_reflect::prost_types::FileDescriptorSet) {
    for file in files
        .file
        .iter_mut()
        .filter(|file| file.package() == "virtax.cluster")
    {
        for message in file
            .message_type
            .iter_mut()
            .filter(|message| message.name() == "State")
        {
            message.field.retain(|field| !HELD.contains(&field.name()));
        }
    }
}

/// The agreed state's fields as the descriptor declares them: name and field
/// number, for the one encoder that writes a kind held as a table at its place.
fn state_fields(
    files: &protox::prost_reflect::prost_types::FileDescriptorSet,
) -> std::io::Result<()> {
    let mut table = String::from("&[\n");
    for file in files
        .file
        .iter()
        .filter(|file| file.package() == "virtax.cluster")
    {
        for message in file
            .message_type
            .iter()
            .filter(|message| message.name() == "State")
        {
            if !message.oneof_decl.is_empty() {
                return Err(std::io::Error::other(
                    "the agreed state has a oneof: prost writes it at its lowest number whatever variant is set, which the one encoder of the kinds held as tables does not follow",
                ));
            }
            for field in &message.field {
                table.push_str(&format!(
                    "    (\"{}\", {}),\n",
                    field.name(),
                    field.number()
                ));
            }
        }
    }
    table.push(']');
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    std::fs::write(out.join("state_fields.rs"), table)
}

fn methods(files: &protox::prost_reflect::prost_types::FileDescriptorSet) -> std::io::Result<()> {
    let mut table = String::from("&[\n");
    for file in &files.file {
        for service in &file.service {
            table.push_str(&format!(
                "    (\"{}.{}\", &[",
                file.package(),
                service.name()
            ));
            for method in &service.method {
                table.push_str(&format!("\"{}\", ", method.name()));
            }
            table.push_str("]),\n");
        }
    }
    table.push(']');
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    std::fs::write(out.join("methods.rs"), table)
}

/// Refuses a field of type virtax.cluster.State in any message, and a
/// method that takes or answers one: the generated type of the agreed state
/// lacks the kinds held as tables, so the whole state travels and is kept
/// only as the bytes `virtax_cluster::state::State` writes and reads (a
/// `bytes` field).
fn no_state_field(
    files: &protox::prost_reflect::prost_types::FileDescriptorSet,
) -> std::io::Result<()> {
    fn refused(
        within: &str,
        message: &protox::prost_reflect::prost_types::DescriptorProto,
    ) -> Option<String> {
        let name = format!("{within}.{}", message.name());
        message
            .field
            .iter()
            .find(|field| field.type_name() == ".virtax.cluster.State")
            .map(|field| format!("{name}.{}", field.name()))
            .or_else(|| {
                message
                    .nested_type
                    .iter()
                    .find_map(|nested| refused(&name, nested))
            })
    }
    let method = files.file.iter().find_map(|file| {
        file.service.iter().find_map(|service| {
            service.method.iter().find_map(|method| {
                [method.input_type(), method.output_type()]
                    .contains(&".virtax.cluster.State")
                    .then(|| format!("{}.{}.{}", file.package(), service.name(), method.name()))
            })
        })
    });
    match method.or_else(|| {
        files.file.iter().find_map(|file| {
            file.message_type
                .iter()
                .find_map(|message| refused(file.package(), message))
        })
    }) {
        Some(field) => Err(std::io::Error::other(format!(
            "{field} carries virtax.cluster.State: the agreed state travels and is kept only as the bytes virtax_cluster::state::State writes, in a bytes field"
        ))),
        None => Ok(()),
    }
}
