// Package gcra is the generic cell rate algorithm shared by the limiters of
// the module. It counts in whole microseconds, as the Redis script does, so
// the in-memory and the Redis limiter make the same decisions.
//
// The state of a subject is its theoretical arrival time (TAT): the time at
// which the subject is back to its full burst. A request of weight n moves it
// n emission intervals forward; it is allowed when the new TAT is at most one
// burst (burst × interval) ahead of now.
package gcra

import "time"

// Interval returns the emission interval of rate requests per period in
// whole microseconds (truncated; at least 1 for a valid ratelimit.Limit).
func Interval(period time.Duration, rate int) int64 {
	return (period / time.Duration(rate)).Microseconds()
}

// Params are the inputs of one decision, all in microseconds but n and burst.
type Params struct {
	// Now is the current time.
	Now int64

	// TAT is the stored theoretical arrival time; 0 (or any time before Now)
	// for a subject without state.
	TAT int64

	// Interval is the emission interval, Period / Rate; > 0.
	Interval int64

	// Burst is the effective burst; > 0.
	Burst int64

	// N is the weight of the request; 1 ≤ N ≤ Burst.
	N int64
}

// Decision is the outcome of one decision, durations in microseconds.
type Decision struct {
	// Allowed reports whether the request fits.
	Allowed bool

	// TAT is the state to store when Allowed (and the request is counted);
	// the unchanged state otherwise.
	TAT int64

	// Remaining is how many more requests of weight 1 would be allowed now,
	// after this one when Allowed; when not, what a smaller request may still
	// take.
	Remaining int64

	// RetryAfter is how long until the request would be allowed; 0 when
	// Allowed.
	RetryAfter int64

	// ResetAfter is how long until the subject is back to its full burst,
	// with the TAT of this decision.
	ResetAfter int64
}

// Decide makes the decision for p. It is the reference of the Redis script:
// a change here is a change there.
func Decide(p Params) Decision {
	tat := max(p.TAT, p.Now)
	burstOffset := p.Interval * p.Burst
	newTAT := tat + p.Interval*p.N
	diff := p.Now - (newTAT - burstOffset) // how far the request is inside the burst

	if diff < 0 {
		return Decision{
			Allowed:    false,
			TAT:        tat,
			Remaining:  max(0, (p.Now-(tat-burstOffset))/p.Interval), // smaller requests may still fit
			RetryAfter: -diff,
			ResetAfter: tat - p.Now,
		}
	}

	return Decision{
		Allowed:    true,
		TAT:        newTAT,
		Remaining:  diff / p.Interval,
		RetryAfter: 0,
		ResetAfter: newTAT - p.Now,
	}
}
