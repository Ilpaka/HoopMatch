package elo_test

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ilyapanov/hoopmatch/backend/internal/rating/elo"
)

func TestExpected_EqualRatingIsHalf(t *testing.T) {
	t.Parallel()
	assert.InDelta(t, 0.5, elo.Expected(1500, 1500), 1e-9)
}

func TestExpected_MonotonicInDifference(t *testing.T) {
	t.Parallel()
	for d := 0; d < 800; d += 50 {
		near := elo.Expected(1500+d, 1500)
		far := elo.Expected(1500+d+50, 1500)
		assert.LessOrEqual(t, near, far, "expected should grow with rating advantage")
	}
}

func TestUpdate_WinIncreasesLossDecreases(t *testing.T) {
	t.Parallel()
	w := elo.Update(1500, 1500, 1)
	l := elo.Update(1500, 1500, 0)
	d := elo.Update(1500, 1500, 0.5)
	assert.Greater(t, w, 1500)
	assert.Less(t, l, 1500)
	assert.Equal(t, 1500, d)
}

// Property: in an equal-strength match, the gain of the winner equals the loss of the loser.
func TestUpdate_ZeroSumOnEqualMatch(t *testing.T) {
	t.Parallel()
	winner := elo.Update(1500, 1500, 1)
	loser := elo.Update(1500, 1500, 0)
	assert.Equal(t, winner-1500, 1500-loser)
}

// Property: applying a win then a loss against the same opponent returns close to the original.
func TestUpdate_Reversible(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 100; i++ {
		a := 800 + rng.Intn(1400)
		b := 800 + rng.Intn(1400)
		next := elo.Update(a, b, 1)
		back := elo.Update(next, b, 0)
		// Returning to within KFactor is acceptable.
		assert.InDelta(t, a, back, elo.KFactor)
	}
}

func TestUpdate_ClampsResult(t *testing.T) {
	t.Parallel()
	upHigh := elo.Update(1500, 1500, 2)
	upWin := elo.Update(1500, 1500, 1)
	assert.Equal(t, upWin, upHigh)

	downNeg := elo.Update(1500, 1500, -1)
	downLoss := elo.Update(1500, 1500, 0)
	assert.Equal(t, downLoss, downNeg)
}

func TestTeamAvg(t *testing.T) {
	t.Parallel()
	assert.Equal(t, elo.DefaultRating, elo.TeamAvg(nil))
	assert.Equal(t, 1500, elo.TeamAvg([]int{1400, 1600}))
}

func TestMatchResult(t *testing.T) {
	t.Parallel()
	a, b := elo.MatchResult(21, 19)
	assert.Equal(t, 1.0, a)
	assert.Equal(t, 0.0, b)
	a, b = elo.MatchResult(15, 21)
	assert.Equal(t, 0.0, a)
	assert.Equal(t, 1.0, b)
	a, b = elo.MatchResult(20, 20)
	assert.Equal(t, 0.5, a)
	assert.Equal(t, 0.5, b)
}

// Property: sum of all players' deltas across many random matches stays bounded.
// (Strict zero-sum doesn't hold because of rounding, but drift should be small.)
func TestUpdate_AggregateDriftIsBounded(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	const matches = 1000
	totalDelta := 0
	for i := 0; i < matches; i++ {
		a := 800 + rng.Intn(1400)
		b := 800 + rng.Intn(1400)
		sa, sb := elo.MatchResult(int32(rng.Intn(30)), int32(rng.Intn(30)))
		na := elo.Update(a, b, sa)
		nb := elo.Update(b, a, sb)
		totalDelta += (na - a) + (nb - b)
	}
	// Less than 1 ELO per match drift on average.
	assert.LessOrEqual(t, abs(totalDelta), matches)
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
