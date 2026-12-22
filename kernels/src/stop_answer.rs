//! What a control route answers while its process is stopping. A shutdown empties the router's export map before the process ends, so a
//! handler that runs or ran meanwhile reads a held volume as absent: its refusal (404 not found, 409 not held) and its "nothing to do" success
//! are answers about the shutdown, not about the volume. [`answers`] is asked for every request, when it arrives and again when its answer is
//! ready (a request already running when the stop began is judged by the second question); `false` is `503 retry_later` in its place.
//! The stop flag is set before the first export leaves the map, so a handler that saw the map emptied is asked with `stopping` true.
//!
//! Mutations (`scripts/verify-kernels.sh --features <m>` must go red): `mut_stop_answers_all` (every answer passes: a stopping daemon answers
//! from its emptied map, as before), `mut_stop_passes_empty_success` (a success that an empty map also gives passes).

use vstd::prelude::*;

verus! {

/// What a route's answer rests on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Facts about the process, not about any volume: liveness, version, counters.
    Process,
    /// A success is work this request did on an export it found (`PUT`, `POST`): it stays true whatever the map holds by now.
    Work,
    /// Anything else (`GET`, `HEAD`, `DELETE`): a success, too, can be read off an empty map (an empty list, a detach with nothing to remove).
    Other,
}

/// When the question is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum At {
    /// The request arrived and no handler has run.
    Arrival,
    /// The handler's answer is ready; `success` is whether it is a 2xx.
    Answer { success: bool },
}

pub open spec fn answers_spec(stopping: bool, route: Route, at: At) -> bool {
    ||| !stopping
    ||| route == Route::Process
    ||| (route == Route::Work && at == At::Answer { success: true })
}

/// Whether the handler's answer (or, at [`At::Arrival`], the handler itself) goes ahead.
pub fn answers(stopping: bool, route: Route, at: At) -> (r: bool)
    ensures
        r == answers_spec(stopping, route, at),
{
    if cfg!(feature = "mut_stop_answers_all") {
        return true;
    }
    if !stopping {
        return true;
    }
    match route {
        Route::Process => true,
        Route::Work => matches!(at, At::Answer { success: true }),
        Route::Other => cfg!(feature = "mut_stop_passes_empty_success") && matches!(at, At::Answer { success: true }),
    }
}

/// A stopping daemon gives no refusal about a volume, and starts no handler for one: the only answers it lets through besides facts about
/// the process are successes that carry their own proof.
pub proof fn thm_a_stopping_daemon_answers_only_what_it_proved(route: Route, at: At)
    ensures
        answers_spec(true, route, at) && route != Route::Process ==> route == Route::Work && at == (At::Answer { success: true }),
{
}

/// Liveness partner of the refusal: a daemon that is not stopping answers everything, and a stopping one still answers its process facts and
/// the work it finished.
pub proof fn lemma_the_stop_refuses_nothing_else(route: Route, at: At)
    ensures
        answers_spec(false, route, at),
        answers_spec(true, Route::Process, at),
        answers_spec(true, Route::Work, (At::Answer { success: true })),
{
}

} // verus!

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTES: [Route; 3] = [Route::Process, Route::Work, Route::Other];
    const WHEN: [At; 3] = [At::Arrival, At::Answer { success: true }, At::Answer { success: false }];

    /// Red under `mut_stop_answers_all` and `mut_stop_passes_empty_success`.
    #[test]
    fn a_stopping_daemon_answers_only_what_it_proved() {
        for route in ROUTES {
            for at in WHEN {
                let proved = route == Route::Process || (route == Route::Work && at == At::Answer { success: true });
                assert_eq!(answers(true, route, at), proved, "{route:?} {at:?}");
                assert!(answers(false, route, at), "{route:?} {at:?}");
            }
        }
    }
}
