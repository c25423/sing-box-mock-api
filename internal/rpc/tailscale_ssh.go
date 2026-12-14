package rpc

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *StartedService) StartTailscaleSSHSession(
	server grpc.BidiStreamingServer[daemon.TailscaleSSHClientMessage, daemon.TailscaleSSHServerMessage],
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

	var sendMu sync.Mutex
	sendMsg := func(msg *daemon.TailscaleSSHServerMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return server.Send(msg)
	}
	sendOutput := func(data string) error {
		return sendMsg(&daemon.TailscaleSSHServerMessage{
			Message: &daemon.TailscaleSSHServerMessage_Output{
				Output: &daemon.TailscaleSSHOutput{Data: []byte(data)},
			},
		})
	}
	finishWithError := func(msg string) error {
		_ = sendMsg(&daemon.TailscaleSSHServerMessage{
			Message: &daemon.TailscaleSSHServerMessage_Error{
				Error: &daemon.TailscaleSSHError{Message: msg},
			},
		})
		return nil
	}

	ep, err := s.engine.GetTailscaleEndpoint(start.GetEndpointTag())
	if err != nil {
		return finishWithError(err.Error())
	}
	if ep.BackendState != "Running" {
		return finishWithError("tailscale endpoint is not running: " + ep.EndpointTag)
	}
	peer := findPeerByAddress(ep, start.GetPeerAddress())
	if peer == nil {
		return finishWithError("peer not found: " + start.GetPeerAddress())
	}
	if !peer.Online {
		return finishWithError("peer is offline: " + peer.HostName)
	}
	if len(peer.SSHHostKeys) == 0 {
		return finishWithError("peer does not advertise SSH host keys: " + peer.HostName)
	}

	username := strings.TrimSpace(start.GetUsername())
	if username == "" {
		username = "root"
	}
	cols := start.GetColumns()
	if cols <= 0 {
		cols = 80
	}
	rows := start.GetRows()
	if rows <= 0 {
		rows = 24
	}
	peerHost := peer.HostName
	if peerHost == "" {
		peerHost = start.GetPeerAddress()
	}

	// 1. Auth banner -> Ready -> Initial prompt
	if err := sendMsg(&daemon.TailscaleSSHServerMessage{
		Message: &daemon.TailscaleSSHServerMessage_AuthBanner{
			AuthBanner: &daemon.TailscaleSSHAuthBanner{
				Message: fmt.Sprintf("Connected to mock Tailscale SSH on %s (%s)\r\n", peerHost, ep.EndpointTag),
			},
		},
	}); err != nil {
		return err
	}
	if err := sendMsg(&daemon.TailscaleSSHServerMessage{
		Message: &daemon.TailscaleSSHServerMessage_Ready{
			Ready: &daemon.TailscaleSSHReady{},
		},
	}); err != nil {
		return err
	}
	prompt := fmt.Sprintf("%s@%s:~$ ", username, peerHost)
	if err := sendOutput(prompt); err != nil {
		return err
	}

	pty := &virtualPTY{
		engine:     s.engine,
		ep:         ep,
		peer:       peer,
		username:   username,
		peerHost:   peerHost,
		prompt:     prompt,
		cols:       cols,
		rows:       rows,
		sendMsg:    sendMsg,
		sendOutput: sendOutput,
	}
	defer pty.close()

	for {
		msg, recvErr := server.Recv()
		if recvErr == io.EOF {
			return nil
		}
		if recvErr != nil {
			return nil
		}

		switch body := msg.GetMessage().(type) {
		case *daemon.TailscaleSSHClientMessage_Resize:
			pty.resize(body.Resize.GetColumns(), body.Resize.GetRows())
		case *daemon.TailscaleSSHClientMessage_Input:
			exitCode, shouldExit, sendErr := pty.handleInput(ctx, body.Input.GetData())
			if sendErr != nil {
				return sendErr
			}
			if shouldExit {
				pty.stopStreaming()
				_ = sendMsg(&daemon.TailscaleSSHServerMessage{
					Message: &daemon.TailscaleSSHServerMessage_Exit{
						Exit: &daemon.TailscaleSSHExit{ExitCode: exitCode},
					},
				})
				return nil
			}
		}
	}
}

type virtualPTY struct {
	engine     *state.StateEngine
	ep         *state.TailscaleEndpointState
	peer       *state.TailscalePeerState
	username   string
	peerHost   string
	prompt     string
	sendMsg    func(*daemon.TailscaleSSHServerMessage) error
	sendOutput func(string) error

	mu            sync.Mutex
	cols          int32
	rows          int32
	lineBuf       []byte
	sawCR         bool
	streamCancel  context.CancelFunc
	streamWG      sync.WaitGroup
}

func (p *virtualPTY) resize(cols, rows int32) {
	p.mu.Lock()
	if cols > 0 {
		p.cols = cols
	}
	if rows > 0 {
		p.rows = rows
	}
	p.mu.Unlock()
}

func (p *virtualPTY) stopStreaming() {
	p.mu.Lock()
	cancel := p.streamCancel
	p.streamCancel = nil
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	p.streamWG.Wait()
}

func (p *virtualPTY) close() {
	p.stopStreaming()
}

func (p *virtualPTY) handleInput(ctx context.Context, data []byte) (exitCode int32, shouldExit bool, err error) {
	for _, b := range data {
		p.mu.Lock()
		isStreaming := p.streamCancel != nil
		p.mu.Unlock()

		if isStreaming {
			if b == 0x03 || b == 'q' || b == 'Q' {
				p.stopStreaming()
				if err := p.sendOutput("^C\r\n" + p.prompt); err != nil {
					return 0, false, err
				}
			}
			continue
		}

		if p.sawCR {
			p.sawCR = false
			if b == '\n' {
				continue
			}
		}

		switch b {
		case 0x03: // Ctrl+C
			p.mu.Lock()
			p.lineBuf = nil
			p.mu.Unlock()
			if err := p.sendOutput("^C\r\n" + p.prompt); err != nil {
				return 0, false, err
			}
		case 0x04: // Ctrl+D
			p.mu.Lock()
			empty := len(p.lineBuf) == 0
			p.mu.Unlock()
			if empty {
				if err := p.sendOutput("\r\nlogout\r\n"); err != nil {
					return 0, false, err
				}
				return 0, true, nil
			}
		case 0x0c: // Ctrl+L
			p.mu.Lock()
			cur := string(p.lineBuf)
			p.mu.Unlock()
			if err := p.sendOutput("\x1b[2J\x1b[H" + p.prompt + cur); err != nil {
				return 0, false, err
			}
		case 0x7f, 0x08: // Backspace / DEL
			p.mu.Lock()
			hasChar := len(p.lineBuf) > 0
			if hasChar {
				p.lineBuf = p.lineBuf[:len(p.lineBuf)-1]
			}
			p.mu.Unlock()
			if hasChar {
				if err := p.sendOutput("\b \b"); err != nil {
					return 0, false, err
				}
			}
		case '\r', '\n':
			if b == '\r' {
				p.sawCR = true
			}
			p.mu.Lock()
			cmdLine := strings.TrimSpace(string(p.lineBuf))
			p.lineBuf = nil
			p.mu.Unlock()
			if err := p.sendOutput("\r\n"); err != nil {
				return 0, false, err
			}
			code, exitCmd, execErr := p.executeCommand(ctx, cmdLine)
			if execErr != nil {
				return 0, false, execErr
			}
			if exitCmd {
				return code, true, nil
			}
		default:
			if b >= 0x20 && b != 0x7f {
				p.mu.Lock()
				p.lineBuf = append(p.lineBuf, b)
				p.mu.Unlock()
				if err := p.sendOutput(string([]byte{b})); err != nil {
					return 0, false, err
				}
			}
		}
	}
	return 0, false, nil
}

func (p *virtualPTY) executeCommand(ctx context.Context, cmdLine string) (int32, bool, error) {
	if cmdLine == "" {
		return 0, false, p.sendOutput(p.prompt)
	}
	fields := strings.Fields(cmdLine)
	cmd := fields[0]
	args := fields[1:]

	switch cmd {
	case "exit":
		var code int32
		if len(args) > 0 {
			if parsed, err := strconv.Atoi(args[0]); err == nil {
				code = int32(parsed)
			}
		}
		return code, true, nil

	case "help":
		out := "\x1b[1mAvailable mock shell commands:\x1b[0m\r\n" +
			"  help, whoami, pwd, uname [-a], uptime, ls, cat <file>,\r\n" +
			"  ip addr, tailscale status, stty size, echo <text>, clear,\r\n" +
			"  ping [host] / top (streaming, Ctrl+C or q to stop), exit [code]\r\n"
		return 0, false, p.sendOutput(out + p.prompt)

	case "whoami":
		return 0, false, p.sendOutput(p.username + "\r\n" + p.prompt)

	case "pwd":
		return 0, false, p.sendOutput("/home/" + p.username + "\r\n" + p.prompt)

	case "uname":
		if len(args) > 0 && args[0] == "-a" {
			return 0, false, p.sendOutput(fmt.Sprintf("Linux %s 6.8.0-mock #1 SMP PREEMPT_DYNAMIC x86_64 GNU/Linux\r\n", p.peerHost) + p.prompt)
		}
		return 0, false, p.sendOutput("Linux\r\n" + p.prompt)

	case "uptime":
		return 0, false, p.sendOutput(" 12:00:00 up 3 days,  4:12,  1 user,  load average: 0.08, 0.05, 0.01\r\n" + p.prompt)

	case "ls":
		return 0, false, p.sendOutput("\x1b[34mREADME.md\x1b[0m  notes.txt  config.json\r\n" + p.prompt)

	case "cat":
		if len(args) == 0 {
			return 0, false, p.sendOutput("cat: missing file operand\r\n" + p.prompt)
		}
		switch args[0] {
		case "README.md":
			return 0, false, p.sendOutput("# Mock Tailscale SSH Node\r\nSimulated virtual PTY (no host commands executed).\r\n" + p.prompt)
		case "notes.txt":
			return 0, false, p.sendOutput("sing-box mock SSH terminal note.\r\n" + p.prompt)
		case "config.json":
			return 0, false, p.sendOutput("{\r\n  \"hostname\": \"" + p.peerHost + "\",\r\n  \"mock\": true\r\n}\r\n" + p.prompt)
		default:
			return 0, false, p.sendOutput("cat: " + args[0] + ": No such file or directory\r\n" + p.prompt)
		}

	case "ip":
		var sb strings.Builder
		sb.WriteString("1: lo: <LOOPBACK,UP> mtu 65536\r\n    inet 127.0.0.1/8 scope host lo\r\n")
		sb.WriteString("2: tailscale0: <POINTOPOINT,MULTICAST,NOARP,UP> mtu 1280\r\n")
		for _, ip := range p.peer.TailscaleIPs {
			if strings.Contains(ip, ":") {
				sb.WriteString("    inet6 " + ip + "/128 scope global\r\n")
			} else {
				sb.WriteString("    inet " + ip + "/32 scope global tailscale0\r\n")
			}
		}
		return 0, false, p.sendOutput(sb.String() + p.prompt)

	case "tailscale":
		var sb strings.Builder
		for _, ug := range p.ep.UserGroups {
			for _, peer := range ug.Peers {
				ip := ""
				if len(peer.TailscaleIPs) > 0 {
					ip = peer.TailscaleIPs[0]
				}
				stateStr := "offline"
				if peer.Online {
					stateStr = "active; direct"
				}
				sb.WriteString(fmt.Sprintf("%-16s %-18s %-8s %s\r\n", ip, peer.HostName, peer.OS, stateStr))
			}
		}
		return 0, false, p.sendOutput(sb.String() + p.prompt)

	case "stty":
		p.mu.Lock()
		rows := p.rows
		cols := p.cols
		p.mu.Unlock()
		return 0, false, p.sendOutput(fmt.Sprintf("%d %d\r\n", rows, cols) + p.prompt)

	case "echo":
		return 0, false, p.sendOutput(strings.Join(args, " ") + "\r\n" + p.prompt)

	case "clear":
		return 0, false, p.sendOutput("\x1b[2J\x1b[H" + p.prompt)

	case "ping", "top":
		target := "100.64.0.1"
		if len(args) > 0 {
			target = args[0]
		}
		streamCtx, cancel := context.WithCancel(ctx)
		p.mu.Lock()
		p.streamCancel = cancel
		p.mu.Unlock()

		tick := 200 * time.Millisecond
		if p.engine.FastTests() {
			tick = 20 * time.Millisecond
		}
		p.streamWG.Add(1)
		go func(mode string) {
			defer p.streamWG.Done()
			ticker := time.NewTicker(tick)
			defer ticker.Stop()
			seq := 1
			for {
				var line string
				if mode == "top" {
					line = fmt.Sprintf("\x1b[32mtop\x1b[0m - %s up 3 days, load avg: 0.08  mem: 48.0M  iter=%d\r\n", p.peerHost, seq)
				} else {
					line = fmt.Sprintf("64 bytes from %s: icmp_seq=%d ttl=64 time=12.%d ms\r\n", target, seq, seq%9)
				}
				if err := p.sendOutput(line); err != nil {
					return
				}
				seq++
				select {
				case <-streamCtx.Done():
					return
				case <-ticker.C:
				}
			}
		}(cmd)
		return 0, false, nil

	default:
		return 0, false, p.sendOutput(cmd + ": command not found\r\n" + p.prompt)
	}
}
