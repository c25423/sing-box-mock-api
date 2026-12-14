package rpc

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	taildropChunkSize          = 16*1024 - 64
	taildropProgressInterval   = 200 * time.Millisecond
	taildropReceiveAckInterval = 1 << 20
)

func (s *StartedService) SubscribeTaildropInbox(
	req *daemon.SubscribeTaildropInboxRequest,
	server grpc.ServerStreamingServer[daemon.TaildropInbox],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.TaildropBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.TaildropBroadcaster.Seq()
		tag, inbox, err := s.engine.TaildropInboxSnapshot(req.GetEndpointTag())
		if err != nil {
			return err
		}
		if err := server.Send(taildropInboxToProto(tag, inbox)); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.TaildropBroadcaster, ch, seq) {
			return nil
		}
	}
}

func taildropInboxToProto(endpointTag string, inbox *state.TaildropInboxState) *daemon.TaildropInbox {
	res := &daemon.TaildropInbox{EndpointTag: endpointTag}
	if inbox == nil {
		return res
	}
	for _, f := range inbox.Files {
		res.Files = append(res.Files, &daemon.TaildropFile{
			Name:       f.Name,
			Size:       f.Size,
			SenderName: f.SenderName,
			ModifiedAt: f.ModifiedAt,
		})
	}
	for _, r := range inbox.Receiving {
		res.Receiving = append(res.Receiving, &daemon.TaildropReceivingFile{
			Name:          r.Name,
			Size:          r.Size,
			ReceivedBytes: r.ReceivedBytes,
			SenderID:      r.SenderID,
			SenderName:    r.SenderName,
		})
	}
	return res
}

func (s *StartedService) MarkTaildropInboxRead(ctx context.Context, req *daemon.MarkTaildropInboxReadRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.MarkTaildropInboxRead(req.GetEndpointTag()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) DownloadTaildropFile(
	req *daemon.DownloadTaildropFileRequest,
	server grpc.ServerStreamingServer[daemon.DownloadTaildropFileChunk],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	data, size, err := s.engine.GetTaildropFile(req.GetEndpointTag(), req.GetName())
	if err != nil {
		return err
	}
	// First chunk MUST declare exact size (including 0-byte files).
	if err := server.Send(&daemon.DownloadTaildropFileChunk{Size: size}); err != nil {
		return err
	}

	delay := s.engine.TaildropDownloadDelay()
	for offset := 0; offset < len(data); {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return status.FromContextError(ctx.Err()).Err()
			case <-timer.C:
			}
		}
		end := offset + taildropChunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := server.Send(&daemon.DownloadTaildropFileChunk{Data: data[offset:end]}); err != nil {
			return err
		}
		offset = end
	}
	return nil
}

func (s *StartedService) DeleteTaildropFile(ctx context.Context, req *daemon.DeleteTaildropFileRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.DeleteTaildropFile(req.GetEndpointTag(), req.GetName()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) CancelTaildropReceiving(ctx context.Context, req *daemon.CancelTaildropReceivingRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.CancelTaildropReceiving(req.GetEndpointTag(), req.GetSenderID(), req.GetName()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) SendTaildropFiles(
	server grpc.BidiStreamingServer[daemon.TaildropSendClientMessage, daemon.TaildropSendServerMessage],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}

	firstMsg, err := server.Recv()
	if err != nil {
		return err
	}
	start := firstMsg.GetStart()
	if start == nil {
		return status.Error(codes.InvalidArgument, "expected start message")
	}
	if len(start.Files) == 0 {
		return status.Error(codes.InvalidArgument, "no files to send")
	}

	ep, err := s.engine.GetTailscaleEndpoint(start.GetEndpointTag())
	if err != nil {
		return err
	}
	if ep.BackendState != "Running" {
		return status.Error(codes.FailedPrecondition, "tailscale endpoint is not running")
	}
	if !ep.CanShareFiles {
		return status.Error(codes.FailedPrecondition, "file sharing not enabled on endpoint")
	}
	var targetPeer *state.TailscalePeerState
	for _, ug := range ep.UserGroups {
		for _, p := range ug.Peers {
			if p.StableID == start.GetPeerStableID() {
				targetPeer = p
				break
			}
		}
		if targetPeer != nil {
			break
		}
	}
	if targetPeer == nil {
		return status.Error(codes.NotFound, "target peer not found: "+start.GetPeerStableID())
	}
	if !targetPeer.CanReceiveFiles {
		return status.Error(codes.FailedPrecondition, "target peer cannot receive files")
	}

	var sendMu sync.Mutex
	sendMsg := func(msg *daemon.TaildropSendServerMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return server.Send(msg)
	}

	var totalReceived int64
	var lastAcked int64

	for index, outgoing := range start.Files {
		fileIndex := int32(index)
		var fileBytes int64
		var lastProgress time.Time

		for {
			msg, recvErr := server.Recv()
			if recvErr == io.EOF {
				return status.Error(codes.InvalidArgument, "unexpected EOF before fileDone")
			}
			if recvErr != nil {
				return recvErr
			}

			switch body := msg.GetMessage().(type) {
			case *daemon.TaildropSendClientMessage_Chunk:
				chunkLen := int64(len(body.Chunk.GetData()))
				fileBytes += chunkLen
				totalReceived += chunkLen

				if totalReceived-lastAcked >= taildropReceiveAckInterval {
					lastAcked = totalReceived
					if err := sendMsg(&daemon.TaildropSendServerMessage{
						Message: &daemon.TaildropSendServerMessage_ReceivedBytes{
							ReceivedBytes: totalReceived,
						},
					}); err != nil {
						return err
					}
				}

				now := time.Now()
				if now.Sub(lastProgress) >= taildropProgressInterval {
					lastProgress = now
					if err := sendMsg(&daemon.TaildropSendServerMessage{
						Message: &daemon.TaildropSendServerMessage_Progress{
							Progress: &daemon.TaildropSendProgress{
								FileIndex: fileIndex,
								SentBytes: fileBytes,
							},
						},
					}); err != nil {
						return err
					}
				}

			case *daemon.TaildropSendClientMessage_FileDone:
				if outgoing.GetSize() >= 0 && fileBytes != outgoing.GetSize() {
					return status.Error(codes.InvalidArgument, "file changed while sending: size mismatch")
				}
				if totalReceived > lastAcked {
					lastAcked = totalReceived
					if err := sendMsg(&daemon.TaildropSendServerMessage{
						Message: &daemon.TaildropSendServerMessage_ReceivedBytes{
							ReceivedBytes: totalReceived,
						},
					}); err != nil {
						return err
					}
				}
				if err := sendMsg(&daemon.TaildropSendServerMessage{
					Message: &daemon.TaildropSendServerMessage_Progress{
						Progress: &daemon.TaildropSendProgress{
							FileIndex:     fileIndex,
							SentBytes:     fileBytes,
							FileCompleted: true,
						},
					},
				}); err != nil {
					return err
				}
				goto nextFile

			default:
				return status.Error(codes.InvalidArgument, "expected chunk or fileDone message")
			}
		}
	nextFile:
	}

	// Server MUST close the stream cleanly right after the final fileDone
	// without waiting for client EOF / 0x01 half-close.
	return nil
}
