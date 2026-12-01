//go:build without_api_service

package include

import "github.com/sagernet/sing-box/adapter/service"

func registerAPIService(*service.Registry) {}
