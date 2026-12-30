use virtax_host_module::{
    CreateFailure, ForgetFailure, LayerIncomplete, NoSuchLayer, OutgoingFailure, PAGE, Storage,
};
use virtax_machine::Bytes;

use crate::common::{
    Base, PAGES, base_page, forgotten, freeze, frozen_layer, layer, mapped, own, pages, read_out,
    removed, stamped,
};

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_received_layer_comes_in_through_the_storage_device() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let base = Base::imported(&control, "under", PAGES);
    let received = layer(&format!("received-{run}"));
    assert_eq!(
        control.receive(&received, Bytes(PAGES * PAGE)).unwrap(),
        Ok(received.clone())
    );
    assert!(
        control
            .receive(&received, Bytes(PAGES * PAGE))
            .unwrap()
            .is_err()
    );
    assert!(
        control
            .receive(&layer(&format!("odd-{run}")), Bytes(PAGE + 1))
            .is_err()
    );
    assert_eq!(
        control
            .create(
                Bytes(PAGES * PAGE),
                &[base.layer.clone(), received.clone()],
                &own()
            )
            .unwrap(),
        Err(CreateFailure::LayerIncomplete(LayerIncomplete {
            layer: received.clone()
        })),
        "a layer cannot go under a region before all of it is there"
    );
    assert!(storage.outgoing(&received).is_err(), "nor be read out");
    assert!(matches!(
        storage.incoming(&layer(&format!("missing-{run}"))).unwrap(),
        Err(NoSuchLayer { .. })
    ));
    assert!(
        storage.incoming(&base.layer).is_err(),
        "only a received layer is written in"
    );

    let incoming = storage.incoming(&received).unwrap().unwrap();
    assert_eq!(incoming.size(), PAGES * PAGE);
    assert!(storage.incoming(&received).is_err(), "one writer at a time");
    let written = [2u64, 3, 4, 10, 63];
    let mut run_of = Vec::new();
    for index in [2u64, 3, 4] {
        run_of.extend(stamped(index, 0xd0));
    }
    incoming.write(2 * PAGE, &run_of).unwrap();
    incoming.write(10 * PAGE, &stamped(10, 0xd0)).unwrap();
    incoming.write(63 * PAGE, &stamped(63, 0xd0)).unwrap();
    assert!(
        incoming.write(64 * PAGE, &base_page(0)).is_err(),
        "nothing past its size"
    );
    assert_eq!(
        pages(&control.holds(&received).unwrap().unwrap()),
        vec![(2, 3), (10, 1), (63, 1)]
    );
    incoming.finish().unwrap();
    assert!(
        storage.incoming(&received).is_err(),
        "a whole layer takes no more pages"
    );

    let (region, mapping) = mapped(
        &control,
        PAGES,
        &[base.layer.clone(), received.clone()],
        &format!("received-{run}"),
    );
    for index in 0..PAGES {
        let wanted = if written.contains(&index) {
            stamped(index, 0xd0)
        } else {
            base_page(index)
        };
        assert_eq!(mapping.page(index), wanted, "page {index}");
    }
    println!(
        "virtax-try: {received} came in through the storage device: its pages read from it, the rest from below"
    );
    assert!(matches!(
        control.forget(&received).unwrap(),
        Err(ForgetFailure::LayerInUse(_))
    ));
    removed(&control, vec![(region, mapping)]);
    forgotten(&control, [&received]);

    let abandoned = layer(&format!("abandoned-{run}"));
    control
        .receive(&abandoned, Bytes(PAGES * PAGE))
        .unwrap()
        .unwrap();
    let incoming = storage.incoming(&abandoned).unwrap().unwrap();
    incoming.write(0, &base_page(0)).unwrap();
    drop(incoming);
    let incoming = storage.incoming(&abandoned).unwrap().unwrap();
    incoming.write(PAGE, &base_page(1)).unwrap();
    assert_eq!(
        pages(&control.holds(&abandoned).unwrap().unwrap()),
        vec![(0, 2)],
        "a writer that went away can be followed by another"
    );
    forgotten(&control, [&abandoned]);
    incoming.write(2 * PAGE, &base_page(2)).unwrap();
    drop(incoming);
    base.forgotten(&control);
}

#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_goes_out_through_the_storage_device_and_back_in() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let base = Base::imported(&control, "out", PAGES);
    let (region, mapping) = mapped(
        &control,
        PAGES,
        std::slice::from_ref(&base.layer),
        &format!("out-{run}"),
    );
    let written = [0, 1, 5, 6, 7, 40];
    for index in written {
        mapping.write(index, 0xe0);
    }
    assert!(matches!(
        storage.outgoing(&region.chain.own).unwrap(),
        Err(OutgoingFailure::NotShared(_))
    ));
    assert!(matches!(
        storage.outgoing(&layer(&format!("missing-{run}"))).unwrap(),
        Err(OutgoingFailure::NoSuchLayer(_))
    ));
    let shared = frozen_layer(&freeze(&control, &region));
    mapping.write(5, 0xe1);
    let outgoing = storage.outgoing(&shared).unwrap().unwrap();
    let runs = outgoing.pages().unwrap();
    assert_eq!(runs, control.holds(&shared).unwrap().unwrap());
    assert_eq!(pages(&runs), vec![(0, 2), (5, 3), (40, 1)]);
    let out = read_out(&storage, &shared);
    for (index, page) in &out {
        assert_eq!(
            page,
            &stamped(*index, 0xe0),
            "page {index} as it was when frozen"
        );
    }
    let mut part = vec![0; 100];
    outgoing.read(6 * PAGE + 50, &mut part).unwrap();
    assert_eq!(part, stamped(6, 0xe0)[50..150]);
    let mut missing = vec![0; PAGE as usize];
    assert_eq!(
        outgoing
            .read(2 * PAGE, &mut missing)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENODATA)
    );
    let from_file = read_out(&storage, &base.layer);
    assert_eq!(from_file.len() as u64, PAGES);
    assert!(
        from_file
            .iter()
            .all(|(index, page)| page == &base_page(*index))
    );
    println!(
        "virtax-try: {shared} went out through the storage device: {} pages in {} runs, as they were when frozen",
        out.len(),
        runs.len()
    );

    let back = layer(&format!("back-{run}"));
    control
        .receive(&back, Bytes(PAGES * PAGE))
        .unwrap()
        .unwrap();
    let incoming = storage.incoming(&back).unwrap().unwrap();
    for (index, page) in &out {
        incoming.write(index * PAGE, page).unwrap();
    }
    incoming.finish().unwrap();
    let (again, restored) = mapped(
        &control,
        PAGES,
        &[base.layer.clone(), back.clone()],
        &format!("back-{run}"),
    );
    for index in 0..PAGES {
        let wanted = if written.contains(&index) {
            stamped(index, 0xe0)
        } else {
            base_page(index)
        };
        assert_eq!(restored.page(index), wanted, "page {index}");
    }
    println!("virtax-try: and came back in as {back}: a region over it reads what was frozen");
    drop(outgoing);
    removed(&control, vec![(region, mapping), (again, restored)]);
    forgotten(&control, [&back, &shared]);
    base.forgotten(&control);
}

/// Hands `pages` pages of `tag`'s pattern into `received` through the storage
/// device, a MiB a write, as the storage server writes them, from page
/// `first` on; the most the module held after any write, and the first
/// write it refused, with how far the hand-in had come.
fn hand_in(
    storage: &Storage,
    received: &virtax_host_module::MemoryLayerName,
    tag: u64,
    pages: u64,
    finish: bool,
) -> (u64, Option<(u64, std::io::Error)>) {
    const AT_ONCE: u64 = 256;
    let control = crate::common::open().expect("the test machine can do this");
    let incoming = storage
        .incoming(received)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let mut most = 0;
    let mut refused = None;
    let mut index = 0;
    while index < pages {
        let count = AT_ONCE.min(pages - index);
        let mut bytes = Vec::with_capacity(
            usize::try_from(count * PAGE).expect("the test machine can do this"),
        );
        for at in index..index + count {
            bytes.extend(crate::away::pattern(tag, at));
        }
        if let Err(error) = incoming.write(index * PAGE, &bytes) {
            refused = Some((index, error));
            break;
        }
        most = most.max(
            control
                .held()
                .expect("the test machine can do this")
                .in_memory
                .0,
        );
        index += count;
    }
    if finish && refused.is_none() {
        incoming.finish().expect("the test machine can do this");
    }
    (most, refused)
}

/// How many of the pages of `received`, read out through the storage device,
/// are not `tag`'s pattern, and how many it has.
fn wrong_pages(
    storage: &Storage,
    received: &virtax_host_module::MemoryLayerName,
    tag: u64,
) -> (u64, u64) {
    let outgoing = storage
        .outgoing(received)
        .expect("the test machine can do this")
        .expect("the test machine can do this");
    let mut wrong = 0;
    let mut had = 0;
    for run in outgoing.pages().expect("the test machine can do this") {
        let mut bytes = vec![0; usize::try_from(run.size.0).expect("the test machine can do this")];
        outgoing
            .read(run.from.0, &mut bytes)
            .expect("the test machine can do this");
        for (offset, page) in (0..).zip(bytes.chunks(PAGE as usize)) {
            had += 1;
            if !crate::away::reads_as(page, tag, run.from.0 / PAGE + offset) {
                wrong += 1;
            }
        }
    }
    (wrong, had)
}

const MIB_PAGES: u64 = (1 << 20) / PAGE;

/// What the module holds beside keep, as for a touch: the pages it is
/// writing back to the put-away file (at most 2048 at once), held until
/// their write ends, and one write's pages for each hand-in that found room
/// at the same moment.
fn over_keep(hand_ins: u64) -> u64 {
    (8 << 20) + hand_ins * (1 << 20)
}

/// A layer handed in counts towards keep as its pages come, and its pages
/// are put away like any others while the rest is still coming: 128 MiB
/// handed in under a keep of 64 MiB comes in whole, the module holding at
/// most keep all the while, and reads out as it was handed in.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_larger_than_keep_comes_in_whole_with_at_most_keep_held() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = crate::away::File::made("hand-in-larger", 256 << 20);
    let keep = 64 << 20;
    let putting_away = crate::away::put_away(&control, &file, keep);
    let pages = 128 * MIB_PAGES;
    let received = layer(&format!("larger-than-keep-{run}"));
    control
        .receive(&received, Bytes(pages * PAGE))
        .unwrap()
        .unwrap();
    let began = std::time::Instant::now();
    let (most, refused) = hand_in(&storage, &received, 0x51, pages, true);
    println!(
        "virtax-try: 128 MiB handed in under a keep of 64 MiB in {:.2} s: at most {} MiB held, {}",
        began.elapsed().as_secs_f64(),
        most >> 20,
        match &refused {
            Some((at, error)) => format!("refused at page {at}: {error}"),
            None => "whole".to_owned(),
        }
    );
    assert!(refused.is_none(), "the layer comes in whole: {refused:?}");
    assert!(
        most <= keep + over_keep(1),
        "the module holds at most keep and what it writes back: {} MiB",
        most >> 20
    );
    assert!(
        control.held().unwrap().put_away.0 > 0,
        "part of it is put away"
    );
    assert_eq!(wrong_pages(&storage, &received, 0x51), (0, pages));
    forgotten(&control, [&received]);
    drop(putting_away);
}

/// Several layers handed in at once share keep, and come in whole: two of
/// 48 MiB, handed in together under a keep of 64 MiB.
#[test]
#[ignore = "needs root and the host module loaded"]
fn two_layers_handed_in_at_once_past_keep_both_come_in_whole() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let file = crate::away::File::made("hand-in-two", 256 << 20);
    let keep = 64 << 20;
    let putting_away = crate::away::put_away(&control, &file, keep);
    let pages = 48 * MIB_PAGES;
    let layers = [
        layer(&format!("at-once-first-{run}")),
        layer(&format!("at-once-second-{run}")),
    ];
    for received in &layers {
        control
            .receive(received, Bytes(pages * PAGE))
            .unwrap()
            .unwrap();
    }
    let answers: Vec<(u64, Option<(u64, std::io::Error)>)> = std::thread::scope(|scope| {
        let handing: Vec<_> = (0u64..)
            .zip(&layers)
            .map(|(tag, received)| {
                scope.spawn(move || {
                    hand_in(&Storage::open().unwrap(), received, 0x60 + tag, pages, true)
                })
            })
            .collect();
        handing.into_iter().map(|one| one.join().unwrap()).collect()
    });
    println!("virtax-try: two layers of 48 MiB at once under a keep of 64 MiB: {answers:?}");
    let storage = Storage::open().unwrap();
    for ((tag, received), (most, refused)) in (0u64..).zip(&layers).zip(&answers) {
        assert!(refused.is_none(), "each comes in whole: {refused:?}");
        assert!(
            *most <= keep + over_keep(2),
            "the module holds at most keep and what it writes back: {} MiB",
            most >> 20
        );
        assert_eq!(wrong_pages(&storage, received, 0x60 + tag), (0, pages));
    }
    forgotten(&control, &layers);
    drop(putting_away);
}

/// A hand-in is refused for want of room only once keep is reached and the
/// put-away file is full as well, and says so with ENOSPC, apart from every
/// failure that passes: 64 MiB under a keep of 16 MiB into a file of 16 MiB.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_hand_in_past_keep_and_a_full_file_is_refused_as_no_room() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = crate::away::File::made("hand-in-full", 16 << 20);
    let putting_away = crate::away::put_away(&control, &file, 16 << 20);
    let pages = 64 * MIB_PAGES;
    let received = layer(&format!("past-a-full-file-{run}"));
    control
        .receive(&received, Bytes(pages * PAGE))
        .unwrap()
        .unwrap();
    let (_, refused) = hand_in(&storage, &received, 0x71, pages, false);
    println!("virtax-try: 64 MiB under a keep of 16 MiB and a file of 16 MiB: {refused:?}");
    let (at, error) = refused.expect("the hand-in is refused");
    assert_eq!(
        error.raw_os_error(),
        Some(libc::ENOSPC),
        "refused as no room: {error}"
    );
    assert!(
        at >= 16 * MIB_PAGES,
        "not before the file is full: page {at}"
    );
    forgotten(&control, [&received]);
    drop(putting_away);
}

/// A page laid again over one put away gives its slot back: a hand-in cut
/// off and handed in again whole leaves the file holding no more than the
/// layer, and once the layer is forgotten, nothing.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_page_laid_over_one_put_away_gives_its_slot_back() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let file = crate::away::File::made("hand-in-again", 256 << 20);
    let putting_away = crate::away::put_away(&control, &file, 16 << 20);
    let pages = 64 * MIB_PAGES;
    let received = layer(&format!("handed-in-again-{run}"));
    control
        .receive(&received, Bytes(pages * PAGE))
        .unwrap()
        .unwrap();
    let (_, first) = hand_in(&storage, &received, 0x81, pages, false);
    assert!(
        first.is_none(),
        "the first hand-in lays every page: {first:?}"
    );
    let once = control.held().unwrap().put_away.0;
    let (_, again) = hand_in(&storage, &received, 0x82, pages, true);
    assert!(again.is_none(), "the second lays every page: {again:?}");
    let twice = control.held().unwrap().put_away.0;
    println!(
        "virtax-try: 64 MiB handed in twice under a keep of 16 MiB: {} MiB put away after the first, {} MiB after the second",
        once >> 20,
        twice >> 20
    );
    assert!(once > 0, "the first hand-in puts pages away");
    assert!(
        twice <= pages * PAGE,
        "the second takes no slot the first kept"
    );
    assert_eq!(wrong_pages(&storage, &received, 0x82), (0, pages));
    forgotten(&control, [&received]);
    assert_eq!(
        control.held().unwrap().put_away.0,
        0,
        "every slot is given back"
    );
    drop(putting_away);
}

/// How fast a layer comes in through the storage device: 256 MiB, with
/// put_away off and with a keep it fits under, in pages a second.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_comes_in_through_the_storage_device_at_its_pace() {
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let pages = 256 * MIB_PAGES;
    let file = crate::away::File::made("hand-in-pace", 256 << 20);
    for put_away in [false, true] {
        let putting_away = put_away.then(|| crate::away::put_away(&control, &file, 1 << 30));
        let received = layer(&format!("at-its-pace-{put_away}-{run}"));
        control
            .receive(&received, Bytes(pages * PAGE))
            .unwrap()
            .unwrap();
        let began = std::time::Instant::now();
        let (_, refused) = hand_in(&storage, &received, 0x91, pages, true);
        let took = began.elapsed().as_secs_f64();
        assert!(refused.is_none(), "{refused:?}");
        println!(
            "virtax-try: 256 MiB handed in with put_away {}: {:.3} s, {:.0} pages/s",
            if put_away { "on, keep 1 GiB" } else { "off" },
            took,
            pages as f64 / took
        );
        forgotten(&control, [&received]);
        drop(putting_away);
    }
}

/// An incoming layer is written only inside itself, whatever place and
/// length a write asks: one at 2^63 - 4096 is refused (EINVAL) before the
/// module sees it; one of 8 KiB at the last page lays that page and stops
/// there, its next byte past the end (EFBIG); one at the page past the end
/// is refused (EFBIG). The layer holds the last page alone.
#[test]
#[ignore = "needs root and the host module loaded"]
fn a_layer_handed_in_takes_bytes_only_inside_itself() {
    use std::os::fd::{AsFd as _, AsRawFd as _};
    const SIZE: u64 = 64;
    let run = std::process::id();
    let control = crate::common::open().unwrap();
    let storage = Storage::open().unwrap();
    let received = layer(&format!("inside-itself-{run}"));
    control
        .receive(&received, Bytes(SIZE * PAGE))
        .unwrap()
        .unwrap();
    let incoming = storage.incoming(&received).unwrap().unwrap();
    let mut bytes = crate::away::pattern(0xa1, SIZE - 1);
    bytes.extend(crate::away::pattern(0xa1, SIZE));
    let written = |at: u64, length: usize| {
        let at = libc::off_t::try_from(at).expect("the place is an offset");
        // SAFETY: `bytes` holds 8 KiB and more than `length`, and lives through the call.
        let answer = unsafe {
            libc::pwrite(
                incoming.as_fd().as_raw_fd(),
                bytes.as_ptr().cast(),
                length,
                at,
            )
        };
        if answer < 0 {
            Err(std::io::Error::last_os_error().raw_os_error())
        } else {
            Ok(answer)
        }
    };
    let near_the_top = written((1 << 63) - PAGE, PAGE as usize);
    let the_last_page = written((SIZE - 1) * PAGE, 2 * PAGE as usize);
    let past_the_end = written(SIZE * PAGE, PAGE as usize);
    println!(
        "virtax-try: a write at 2^63 - 4096: {near_the_top:?}; 8 KiB at the last page: {the_last_page:?}; at the page past the end: {past_the_end:?}"
    );
    assert_eq!(near_the_top, Err(Some(libc::EINVAL)));
    assert_eq!(
        the_last_page,
        Ok(4096),
        "the last page is laid, and no byte past it"
    );
    assert_eq!(past_the_end, Err(Some(libc::EFBIG)));
    assert_eq!(
        incoming
            .write((SIZE - 1) * PAGE, &bytes)
            .map_err(|error| error.raw_os_error()),
        Err(Some(libc::EFBIG)),
        "the rest of a write past the end is refused"
    );
    assert_eq!(
        pages(&control.holds(&received).unwrap().unwrap()),
        vec![(SIZE - 1, 1)]
    );
    drop(incoming);
    forgotten(&control, [&received]);
}
