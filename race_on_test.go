//go:build race

package redis

// raceEnabled: the race detector randomly drops sync.Pool items, so exact
// allocation counts do not hold under -race.
const raceEnabled = true
