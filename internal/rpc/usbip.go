package rpc

import (
	"io"
	"sync"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *StartedService) SubscribeUSBIPServerStatus(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.USBIPServerStatusUpdate]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.USBIPBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.USBIPBroadcaster.Seq()
		if err := server.Send(&daemon.USBIPServerStatusUpdate{
			Servers: s.engine.USBIPSnapshot(),
		}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.USBIPBroadcaster, ch, seq) {
			return nil
		}
	}
}

func (s *StartedService) ProvideUSBDevices(
	server grpc.BidiStreamingServer[daemon.USBProviderMessage, daemon.USBServerMessage],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}

	streamID := s.engine.NextUSBStreamID()
	defer s.engine.DetachAllUSBDevicesForStream(streamID)

	var sendMu sync.Mutex
	sendMsg := func(msg *daemon.USBServerMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return server.Send(msg)
	}

	for {
		msg, err := server.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		switch body := msg.GetMessage().(type) {
		case *daemon.USBProviderMessage_Attach:
			attach := body.Attach
			deviceID := attach.GetDescriptor_().GetDeviceId()
			busID, attachErr := s.engine.AttachUSBDevice(streamID, attach.GetServerTag(), attach.GetDescriptor_())
			if attachErr != nil {
				if sendErr := sendMsg(&daemon.USBServerMessage{
					Message: &daemon.USBServerMessage_Error{
						Error: &daemon.USBError{
							DeviceId: deviceID,
							Message:  attachErr.Error(),
						},
					},
				}); sendErr != nil {
					return sendErr
				}
				continue
			}
			if sendErr := sendMsg(&daemon.USBServerMessage{
				Message: &daemon.USBServerMessage_Ready{
					Ready: &daemon.USBDeviceReady{
						DeviceId: deviceID,
						BusId:    busID,
					},
				},
			}); sendErr != nil {
				return sendErr
			}

		case *daemon.USBProviderMessage_Detach:
			s.engine.DetachUSBDevice(streamID, body.Detach.GetDeviceId())

		case *daemon.USBProviderMessage_UrbResponse:
			// Kernel URB responses are ignored safely in mock mode.
		}
	}
}
