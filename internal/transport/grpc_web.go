package transport

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net/http"
	"strings"

	"google.golang.org/grpc"
)

const (
	contentTypeGRPC        = "application/grpc"
	contentTypeGRPCWeb     = "application/grpc-web"
	contentTypeGRPCWebText = "application/grpc-web-text"
)

func serveGRPCWeb(grpcServer *grpc.Server, w http.ResponseWriter, r *http.Request) {
	reqCT := r.Header.Get("Content-Type")
	isTextFormat := strings.HasPrefix(reqCT, contentTypeGRPCWebText)
	webContentType := contentTypeGRPCWeb
	if isTextFormat {
		webContentType = contentTypeGRPCWebText
	}

	grpcReq := r.Clone(r.Context())
	if isTextFormat {
		grpcReq.Body = &bodyReadCloser{
			Reader: base64.NewDecoder(base64.StdEncoding, r.Body),
			Closer: r.Body,
		}
	}
	// grpc-go's Server.ServeHTTP requires HTTP/2 and application/grpc*.
	grpcReq.ProtoMajor = 2
	grpcReq.ProtoMinor = 0
	grpcReq.Header.Set("Content-Type", strings.Replace(reqCT, webContentType, contentTypeGRPC, 1))
	grpcReq.Header.Del("Content-Length")

	resp := newWebResponseWriter(w, isTextFormat)
	grpcServer.ServeHTTP(resp, grpcReq)
	resp.finish()
}

type bodyReadCloser struct {
	io.Reader
	io.Closer
}

type webResponseWriter struct {
	writer       http.ResponseWriter
	rawWriter    http.ResponseWriter
	header       http.Header
	contentType  string
	wroteHeaders bool
	wroteBody    bool
}

func newWebResponseWriter(w http.ResponseWriter, isTextFormat bool) *webResponseWriter {
	resp := &webResponseWriter{
		writer:      w,
		rawWriter:   w,
		header:      make(http.Header),
		contentType: contentTypeGRPCWeb,
	}
	if isTextFormat {
		resp.writer = newBase64ResponseWriter(w)
		resp.contentType = contentTypeGRPCWebText
	}
	return resp
}

func (w *webResponseWriter) Header() http.Header {
	return w.header
}

func (w *webResponseWriter) Write(content []byte) (int, error) {
	if !w.wroteHeaders {
		w.prepareHeaders(false)
		w.wroteHeaders = true
	}
	w.wroteBody = true
	return w.writer.Write(content)
}

func (w *webResponseWriter) WriteHeader(statusCode int) {
	if !w.wroteHeaders {
		w.prepareHeaders(false)
		w.wroteHeaders = true
	}
	w.writer.WriteHeader(statusCode)
}

func (w *webResponseWriter) Flush() {
	if w.wroteHeaders || w.wroteBody {
		flushWriter(w.writer)
	}
}

func (w *webResponseWriter) prepareHeaders(includeTrailers bool) {
	rawHeader := w.rawWriter.Header()
	for key, values := range w.header {
		isTrailerPrefixed := strings.HasPrefix(key, http.TrailerPrefix)
		canonicalKey := http.CanonicalHeaderKey(strings.TrimPrefix(key, http.TrailerPrefix))
		if canonicalKey == "Trailer" {
			continue
		}
		if !includeTrailers && (isTrailerPrefixed || isGRPCTrailerKey(canonicalKey)) {
			continue
		}
		if canonicalKey == "Content-Type" {
			newValues := make([]string, 0, len(values))
			for _, value := range values {
				newValues = append(newValues, strings.Replace(value, contentTypeGRPC, w.contentType, 1))
			}
			values = newValues
		}
		rawHeader[canonicalKey] = append([]string(nil), values...)
	}
	if rawHeader.Get("Content-Type") == "" {
		rawHeader.Set("Content-Type", w.contentType)
	}
}

func (w *webResponseWriter) finish() {
	if w.wroteHeaders || w.wroteBody {
		w.writeTrailerFrame(false)
		return
	}
	// Trailers-only response (e.g. immediate gRPC error): expose Grpc-Status /
	// Grpc-Message in HTTP headers AND write a 0x80 trailer frame in the body
	// so both Connect-Web and raw gRPC-Web frame parsers receive the status.
	w.prepareHeaders(true)
	w.wroteHeaders = true
	w.writer.WriteHeader(http.StatusOK)
	w.writeTrailerFrame(true)
}

func (w *webResponseWriter) writeTrailerFrame(forceIncludeTrailers bool) {
	flushedKeys := make(map[string]bool)
	if !forceIncludeTrailers {
		for key := range w.rawWriter.Header() {
			flushedKeys[strings.ToLower(key)] = true
		}
	}
	trailerHeader := make(http.Header)
	for key, values := range w.header {
		lowerKey := strings.ToLower(strings.TrimPrefix(key, http.TrailerPrefix))
		if lowerKey == "trailer" {
			continue
		}
		if forceIncludeTrailers {
			if !strings.HasPrefix(key, http.TrailerPrefix) && !isGRPCTrailerKey(http.CanonicalHeaderKey(lowerKey)) {
				continue
			}
		} else if flushedKeys[lowerKey] {
			continue
		}
		trailerHeader[lowerKey] = values
	}
	var trailerBuf bytes.Buffer
	_ = trailerHeader.Write(&trailerBuf)
	_, _ = w.writer.Write(webMetadataFrameHeader(trailerBuf.Len()))
	_, _ = w.writer.Write(trailerBuf.Bytes())
	flushWriter(w.writer)
}

func isGRPCTrailerKey(canonicalKey string) bool {
	switch canonicalKey {
	case "Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin":
		return true
	default:
		return false
	}
}

func webMetadataFrameHeader(payloadLength int) []byte {
	return binary.BigEndian.AppendUint32([]byte{1 << 7}, uint32(payloadLength))
}

func flushWriter(w http.ResponseWriter) {
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

type base64ResponseWriter struct {
	wrapped http.ResponseWriter
	encoder io.WriteCloser
}

func newBase64ResponseWriter(wrapped http.ResponseWriter) http.ResponseWriter {
	w := &base64ResponseWriter{wrapped: wrapped}
	w.encoder = base64.NewEncoder(base64.StdEncoding, wrapped)
	return w
}

func (w *base64ResponseWriter) Header() http.Header {
	return w.wrapped.Header()
}

func (w *base64ResponseWriter) Write(content []byte) (int, error) {
	return w.encoder.Write(content)
}

func (w *base64ResponseWriter) WriteHeader(statusCode int) {
	w.wrapped.WriteHeader(statusCode)
}

func (w *base64ResponseWriter) Flush() {
	_ = w.encoder.Close()
	w.encoder = base64.NewEncoder(base64.StdEncoding, w.wrapped)
	flushWriter(w.wrapped)
}
