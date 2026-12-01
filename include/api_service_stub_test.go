//go:build without_api_service

package include

import "testing"

func TestAPIServiceExcluded(t *testing.T) {
	registry := ServiceRegistry()
	if _, ok := registry.CreateOptions("api"); ok {
		t.Fatal("router profile must exclude the API service")
	}
	if _, ok := registry.CreateOptions("resolved"); !ok {
		t.Fatal("router profile must retain other service registrations")
	}
}
