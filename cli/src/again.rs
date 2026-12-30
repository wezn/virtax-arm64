use std::future::Future;
use std::time::Duration;

use crate::failure::Failure;

/// How often a call that waits is asked again when it breaks, and how long vx waits before each time.
const AGAIN: u32 = 20;
const PAUSE: Duration = Duration::from_millis(500);

fn broke(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::Unknown
    )
}

/// A pairing's wait, asked again when it breaks before it is answered: a
/// control node that stops ends the calls it was answering at once and is
/// back within about a second, and the wait is the same question. After a try
/// that broke, a refusal as too many waiting is taken for the earlier wait
/// still held where control has not seen its caller go, and asked again with
/// the same pause for as long as a pairing lasts.
pub async fn paired_again<T, Answer>(ask: impl FnMut() -> Answer) -> Result<T, Failure>
where
    Answer: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    held_again(ask, PAUSE, virtax_control_api::PAIRING_LASTS).await
}

async fn held_again<T, Answer>(
    mut ask: impl FnMut() -> Answer,
    pause: Duration,
    lasts: Duration,
) -> Result<T, Failure>
where
    Answer: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    let until = tokio::time::Instant::now() + lasts;
    let mut broken = 0;
    let mut held = false;
    loop {
        match ask().await {
            Ok(answer) => return Ok(answer.into_inner()),
            Err(status) if broke(&status) && broken < AGAIN => {
                broken += 1;
                held = true;
                tokio::time::sleep(pause).await;
            }
            Err(status)
                if held
                    && status.code() == tonic::Code::ResourceExhausted
                    && tokio::time::Instant::now() + pause < until =>
            {
                tokio::time::sleep(pause).await;
            }
            Err(status) => return Err(status.into()),
        }
    }
}

/// The same for a call made through the Rust SDK: it is asked again when no answer came.
pub async fn asked_again_sdk<T, Answer>(mut ask: impl FnMut() -> Answer) -> Result<T, Failure>
where
    Answer: Future<Output = Result<T, virtax::Error>>,
{
    let mut broken = 0;
    loop {
        match ask().await {
            Ok(answer) => return Ok(answer),
            Err(virtax::Error::Transport(_)) if broken < AGAIN => {
                broken += 1;
                tokio::time::sleep(PAUSE).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use super::*;

    fn answers(codes: &[Option<tonic::Code>]) -> Mutex<VecDeque<Option<tonic::Code>>> {
        Mutex::new(codes.iter().copied().collect())
    }

    async fn waited(
        said: &Mutex<VecDeque<Option<tonic::Code>>>,
        lasts: Duration,
    ) -> (Result<u8, Failure>, usize) {
        let asked = Mutex::new(0usize);
        let answer = held_again(
            || {
                *asked
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
                let next = said
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .pop_front()
                    .unwrap_or(Some(tonic::Code::ResourceExhausted));
                async move {
                    match next {
                        None => Ok(tonic::Response::new(7u8)),
                        Some(code) => Err(tonic::Status::new(code, "said")),
                    }
                }
            },
            Duration::from_millis(5),
            lasts,
        )
        .await;
        let asked = *asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (answer, asked)
    }

    /// A wait whose call was cut, asked again while control still holds the
    /// cut one, is asked again until it is answered.
    #[tokio::test]
    async fn a_pairing_wait_asked_again_after_a_cut_waits_out_the_wait_still_held() {
        let exhausted = Some(tonic::Code::ResourceExhausted);
        let said = answers(&[
            Some(tonic::Code::Unavailable),
            exhausted,
            exhausted,
            exhausted,
            None,
        ]);
        let (answer, asked) = waited(&said, Duration::from_secs(10)).await;
        assert_eq!(answer.ok(), Some(7));
        assert_eq!(asked, 5);
    }

    /// Too many waiting is the answer when no try broke before it, and once
    /// a pairing could last no longer.
    #[tokio::test]
    async fn too_many_waiting_is_the_answer_unless_a_try_broke_and_the_pairing_lasts() {
        let said = answers(&[Some(tonic::Code::ResourceExhausted), None]);
        let (answer, asked) = waited(&said, Duration::from_secs(10)).await;
        assert!(answer.is_err());
        assert_eq!(asked, 1);

        let said = answers(&[Some(tonic::Code::Unavailable)]);
        let (answer, asked) = waited(&said, Duration::from_millis(100)).await;
        assert!(
            answer.is_err(),
            "refused once the pairing could last no longer"
        );
        assert!((3..=40).contains(&asked), "{asked}");
    }
}
