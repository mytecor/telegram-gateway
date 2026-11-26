package mtproto

import (
	"context"
	"fmt"
	"io"
	"mime"
	"strings"

	"github.com/mytecor/telegram-gateway/client"
	"github.com/mytecor/telegram-gateway/internal/httpapi"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type fileLocation struct {
	meta     client.Media
	dc       int
	location tg.InputFileLocationClass
}

func attachment(message *tg.Message) (fileLocation, bool) {
	switch media := message.Media.(type) {
	case *tg.MessageMediaPhoto:
		p, ok := media.Photo.(*tg.Photo)
		if !ok || media.TTLSeconds != 0 {
			return fileLocation{}, false
		}
		var size, width, height int
		var thumb string
		for _, raw := range p.Sizes {
			var n, w, h int
			switch variant := raw.(type) {
			case *tg.PhotoSize:
				n, w, h = variant.Size, variant.W, variant.H
			case *tg.PhotoSizeProgressive:
				for _, part := range variant.Sizes {
					n = max(n, part)
				}
				w, h = variant.W, variant.H
			}
			if n > 0 && int64(w)*int64(h) >= int64(width)*int64(height) {
				size, width, height, thumb = n, w, h, raw.GetType()
			}
		}
		if thumb != "" {
			meta := client.Media{ID: "photo-" + decimal(p.ID) + "-" + thumb, Kind: "photo", Size: int64(size), MIMEType: "image/jpeg", Width: width, Height: height}
			return fileLocation{meta, p.DCID, p.AsInputPhotoFileLocation(thumb)}, true
		}
	case *tg.MessageMediaDocument:
		d, ok := media.Document.(*tg.Document)
		if !ok || media.TTLSeconds != 0 {
			return fileLocation{}, false
		}
		for _, attr := range d.Attributes {
			if video, ok := attr.(*tg.DocumentAttributeVideo); ok {
				contentType, _, err := mime.ParseMediaType(d.MimeType)
				if err != nil || !strings.HasPrefix(contentType, "video/") {
					contentType = "application/octet-stream"
				}
				meta := client.Media{ID: "video-" + decimal(d.ID), Kind: "video", Size: d.Size, MIMEType: contentType,
					Width: video.W, Height: video.H, Duration: video.Duration}
				return fileLocation{meta, d.DCID, d.AsInputDocumentFileLocation("")}, true
			}
		}
	}
	return fileLocation{}, false
}

type remoteFile struct {
	backend *Backend
	chat    int64
	message int
	fileLocation
}

func (b *Backend) Media(ctx context.Context, chat int64, message int, mediaID string) (httpapi.Attachment, error) {
	file, err := b.loadFile(ctx, chat, message, mediaID)
	if err != nil {
		return nil, err
	}
	return remoteFile{backend: b, chat: chat, message: message, fileLocation: file}, nil
}

func (b *Backend) loadFile(ctx context.Context, chat int64, message int, mediaID string) (fileLocation, error) {
	found, err := b.byID(ctx, chat, []int{message})
	if err != nil {
		return fileLocation{}, err
	}
	if msg := found[message]; msg != nil {
		if file, ok := attachment(msg); ok && file.meta.ID == mediaID {
			return file, nil
		}
	}
	return fileLocation{}, httpapi.ErrNotFound
}

func (f remoteFile) Metadata() client.Media { return f.meta }

func (f remoteFile) Open(ctx context.Context, start, length int64) (io.Reader, error) {
	if start < 0 || length <= 0 || start > f.meta.Size-length {
		return nil, fmt.Errorf("invalid media span")
	}
	reader := &fileReader{ctx: ctx, pos: start, end: start + length}
	location := f.fileLocation
	refreshed := false
	reader.get = func(offset int64, limit int) ([]byte, error) {
		for {
			invoker, err := f.backend.client.FileDC(ctx, location.dc)
			if err != nil {
				return nil, err
			}
			reply, err := tg.NewClient(invoker).UploadGetFile(ctx, &tg.UploadGetFileRequest{
				Precise: true, Location: location.location, Offset: offset, Limit: limit,
			})
			if !refreshed && tgerr.Is(err, "FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID") {
				refreshed = true
				location, err = f.backend.loadFile(ctx, f.chat, f.message, f.meta.ID)
				if err != nil {
					return nil, err
				}
				if location.meta.Size != f.meta.Size {
					return nil, httpapi.ErrNotFound
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			if file, ok := reply.(*tg.UploadFile); ok {
				return file.Bytes, nil
			}
			return nil, fmt.Errorf("unexpected Telegram file response")
		}
	}
	// Fetch the first chunk before committing the HTTP status.
	if err := reader.fill(); err != nil {
		return nil, err
	}
	return reader, nil
}

type fileReader struct {
	ctx      context.Context
	get      func(offset int64, limit int) ([]byte, error)
	pos, end int64
	buf      []byte
}

func (r *fileReader) fill() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if r.pos >= r.end {
		return io.EOF
	}
	const quantum, chunk, boundary = 1024, 128 << 10, 1 << 20
	offset := r.pos / quantum * quantum
	skip := r.pos - offset
	want := min(r.end-offset, chunk, boundary-offset%boundary)
	limit := int((want + quantum - 1) / quantum * quantum)
	data, err := r.get(offset, limit)
	if err != nil {
		return err
	}
	if int64(len(data)) < want {
		return io.ErrUnexpectedEOF
	}
	r.buf = data[skip:want]
	return nil
}

func (r *fileReader) Read(out []byte) (int, error) {
	if len(out) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(r.buf) == 0 {
		if err := r.fill(); err != nil {
			return 0, err
		}
	}
	n := copy(out, r.buf)
	r.pos += int64(n)
	r.buf = r.buf[n:]
	return n, nil
}
