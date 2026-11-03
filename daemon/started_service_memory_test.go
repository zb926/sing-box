package daemon

import (
	"context"
	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/include"
	"testing"
)

func TestCloseServiceReleasesFailedInstance(t *testing.T) {
	ctx := box.Context(context.Background(), include.InboundRegistry(), include.OutboundRegistry(), include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry())
	service := NewStartedService(ServiceOptions{Context: ctx})
	defer service.Close()
	instance, err := service.newInstance("{}", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	service.instance = instance
	service.serviceStatus = &ServiceStatus{Status: ServiceStatus_FATAL}
	if err := service.CloseService(); err != nil {
		t.Fatalf("failed instance was not released: %v", err)
	}
	if service.instance != nil {
		t.Fatal("failed instance still retained")
	}
	select {
	case <-instance.ctx.Done():
	default:
		t.Fatal("failed instance context still running")
	}
}
