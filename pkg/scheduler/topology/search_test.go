/*
Copyright 2026 The HAMi Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package topology

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAssignWithinStop(t *testing.T) {
	nodes := []string{"a", "b"}
	fits := map[string]DomainFit{
		"a": {Admits: []bool{true, true}, Capacity: 1},
		"b": {Admits: []bool{true, true}, Capacity: 1},
	}
	t.Run("fast path", func(t *testing.T) {
		budget := &SearchBudget{Stop: func() bool { return true }}
		_, ok := AssignWithin(nodes, fits, "", 2, budget)
		require.False(t, ok)
		require.Zero(t, budget.Attempts)
	})
	t.Run("fallback", func(t *testing.T) {
		stop := false
		budget := &SearchBudget{Stop: func() bool { return stop }}
		_, ok := AssignWithin(nodes, fits, "", 2, budget, func(_ string, _ []int) bool {
			// Reject the fast match and interrupt the first fallback attempt.
			stop = budget.Attempts > 0
			return false
		})
		require.False(t, ok)
		require.Equal(t, 1, budget.Attempts)
	})
}
