//go:build !without_api_service

package include

import "testing"

func TestAPIServiceAvailable(t *testing.T) {
	if _, ok := ServiceRegistry().CreateOptions("api"); !ok {
		t.Fatal("full build must retain the API service")
	}
}
