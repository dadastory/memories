package core

import (
	"bufio"
	"context"
	"io"
	"net/http"

	"github.com/pulsejet/memories/go-vod/ffmpeg"
)

// ServeCompatible uses the already-authorized native manager and its shared
// encoder budget. It is cancelled with the HTTP request and leaves no partial
// artifact. It serves progressively without a new job or cache owner.
func (m *Manager) ServeCompatible(w http.ResponseWriter, r *http.Request) {
	contentType := "video/webm"
	if m.probe.AudioOnly {
		contentType = "audio/webm"
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		return
	}

	// Keep the policy's highest rendition for readable compatible playback.
	var stream *Stream
	for _, candidate := range m.streams {
		if stream == nil || candidate.height > stream.height {
			stream = candidate
		}
	}
	if stream == nil || (m.c.EncoderSlots != nil && !m.c.EncoderSlots.TryAcquire(1)) {
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if m.c.EncoderSlots != nil {
		defer m.c.EncoderSlots.Release(1)
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	cmd := ffmpeg.Command(ctx, m.c.FFmpeg, ffmpeg.CompatibleArgs(stream.spec(0, false))...)
	output, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	reader := bufio.NewReaderSize(output, 32*1024)
	if _, err = reader.Peek(1); err != nil {
		cancel()
		_ = cmd.Wait()
		if r.Context().Err() == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return
	}
	w.Header().Set("Content-Type", contentType)
	if deadline, ok := ctx.Deadline(); ok {
		_ = http.NewResponseController(w).SetWriteDeadline(deadline)
	}
	_, copyErr := io.Copy(w, reader)
	if copyErr != nil {
		cancel()
	}
	if err := cmd.Wait(); err != nil && copyErr == nil && r.Context().Err() == nil {
		panic(http.ErrAbortHandler)
	}
}
