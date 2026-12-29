package s3api

import (
	"encoding/xml"
	"io"
	"net/http"
	"sync"
	"time"
)

var keepAliveInterval = time.Second

// keepAliveData is enough for the AWS SDK for C++, which gives up after 3 s with
// less than 1 byte/s.
const keepAliveData = "        "

// writeWhenDone answers with the document that work returns. While that takes
// long, it sends white space, so that the client does not take the connection
// for dead. The status is 200 then, even if work fails. AWS says of copies that
// clients have to look for an error in the body.
func (s3a *S3ApiServer) writeWhenDone(w http.ResponseWriter, r *s3Request, work func() (any, error)) error {
	begun := false
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(keepAliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
			case <-stop:
				return
			}
			data := keepAliveData
			if !begun {
				begun = true
				w.Header().Set("Content-Type", "application/xml")
				data = xml.Header // white space cannot come before it
			}
			io.WriteString(w, data)
			http.NewResponseController(w).Flush()
		}
	}()
	// From here on, w belongs to this function again.
	halt := sync.OnceFunc(func() {
		close(stop)
		<-stopped
	})
	defer halt() // even if work panics

	document, err := work()
	halt()
	if !begun {
		if err == nil {
			writeDocument(w, http.StatusOK, document)
		}
		return err
	}
	if err != nil {
		document = newErrorResponse(r, s3a.clientError(r, err))
	}
	body, err := xml.Marshal(document)
	if err != nil {
		panic(err)
	}
	w.Write(body)
	return nil
}
