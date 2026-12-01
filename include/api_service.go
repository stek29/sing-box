//go:build !without_api_service

package include

import (
	"github.com/sagernet/sing-box/adapter/service"
	"github.com/sagernet/sing-box/service/api"
)

func registerAPIService(registry *service.Registry) {
	api.RegisterService(registry)
}
