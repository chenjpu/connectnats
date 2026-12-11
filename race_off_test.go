//go:build !race

package connectnats

// raceEnabled lets allocation gates skip under -race: the race runtime
// allocates into the same counters the gate reads.
const raceEnabled = false
