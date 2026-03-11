// Package elo implements the classic Arpad ELO rating system, generalised to teams.
package elo

import "math"

// KFactor is the change-rate. 32 is the typical default for amateurs.
const KFactor = 32.0

// DefaultRating is the initial rating granted to a new player.
const DefaultRating = 1200

// Expected returns the probability that a player with rating `self` beats
// a player with rating `opponent`, in [0, 1].
func Expected(self, opponent int) float64 {
	return 1.0 / (1.0 + math.Pow(10, float64(opponent-self)/400.0))
}

// Update returns the new rating after a single result.
// result ∈ {0, 0.5, 1} for loss/draw/win.
func Update(self, opponent int, result float64) int {
	if result < 0 {
		result = 0
	}
	if result > 1 {
		result = 1
	}
	delta := KFactor * (result - Expected(self, opponent))
	return int(math.Round(float64(self) + delta))
}

// TeamAvg returns the mean rating of a team. Empty slices return DefaultRating.
func TeamAvg(ratings []int) int {
	if len(ratings) == 0 {
		return DefaultRating
	}
	sum := 0
	for _, r := range ratings {
		sum += r
	}
	return sum / len(ratings)
}

// MatchResult returns the (teamA, teamB) result values according to scores.
func MatchResult(scoreA, scoreB int32) (float64, float64) {
	switch {
	case scoreA > scoreB:
		return 1.0, 0.0
	case scoreA < scoreB:
		return 0.0, 1.0
	default:
		return 0.5, 0.5
	}
}
