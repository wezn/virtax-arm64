//! The words of what a worker is short of, with the point a machine starts
//! from and the memory under the worker's machines, from the thirteenth rules.

use super::clause;
const GIB: u64 = 1 << 30;

/// From the thirteenth rules a worker's short says what the point a machine
/// starts from needs there, and what of the worker's given is the memory of
/// the points its machines start from; below them, nothing of either.
#[test]
fn a_short_says_what_the_point_under_the_machine_needs_there() {
    use super::super::Short;
    assert_eq!(
        clause(
            "w1",
            &Short::Memory {
                free: 3 * GIB,
                total: 8 * GIB,
                needs: 4 * GIB,
                point: 2 * GIB,
            }
        ),
        "w1 has 3.0 GiB free of 8.0 GiB and the machine needs 4.0 GiB, and the point it starts from needs 2.0 GiB more there"
    );
    assert_eq!(
        clause(
            "w1",
            &Short::MayGive {
                given: 4 * GIB,
                total: 8 * GIB,
                times: 1.0,
                needs: 5 * GIB,
                point: 3 * GIB,
                under: 2 * GIB,
            }
        ),
        "w1 has given 4.0 GiB (2.0 GiB of it the memory of the points its machines start from) of the 8.0 GiB it may give (8.0 GiB times 1) and the machine needs 5.0 GiB, and the point it starts from needs 3.0 GiB more there"
    );
    assert_eq!(
        clause(
            "w1",
            &Short::Memory {
                free: 3 * GIB,
                total: 8 * GIB,
                needs: 4 * GIB,
                point: 0,
            }
        ),
        "w1 has 3.0 GiB free of 8.0 GiB and the machine needs 4.0 GiB"
    );
}
