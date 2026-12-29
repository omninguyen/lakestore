package s3api

import (
	"time"
)

const (
	ownerProperty = "owner" // the only one that a namespace can have
	maxOwner      = 255     // bytes
)

// icebergNamespaceDescription is what createNamespace and loadNamespaceMetadata say.
type icebergNamespaceDescription struct {
	Namespace  [1]string         `json:"namespace"`
	Properties map[string]string `json:"properties"`
}

func newIcebergNamespaceDescription(namespace *NamespaceMetadata) icebergNamespaceDescription {
	properties := make(map[string]string)
	if namespace.Owner != "" {
		properties[ownerProperty] = namespace.Owner
	}
	return icebergNamespaceDescription{[1]string{namespace.Name}, properties}
}

// IcebergListNamespacesHandler serves listNamespaces.
func (s3a *S3ApiServer) IcebergListNamespacesHandler(r *s3Request) (any, error) {
	bucket, err := s3a.parseTableBucketARN(r.pathValue("prefix"))
	if err != nil {
		return nil, err
	}
	result := struct {
		NextPageToken string      `json:"next-page-token,omitempty"`
		Namespaces    [][1]string `json:"namespaces"`
	}{Namespaces: [][1]string{}}
	if parent := r.URL.Query().Get("parent"); parent != "" { // namespaces have no others in them
		if !tableNameFormat.MatchString(parent) {
			return nil, ErrNoSuchNamespace
		}
		if _, err := s3a.metadata.GetNamespace(r.Context(), bucket, parent); err != nil {
			return nil, err
		}
		return result, nil
	}
	namespaces, token, err := icebergList(r, func(after string, limit int) ([]*NamespaceMetadata, error) {
		return s3a.metadata.ListNamespaces(r.Context(), bucket, "", after, limit)
	}, func(namespace *NamespaceMetadata) string { return namespace.Name })
	if err != nil {
		return nil, err
	}
	result.NextPageToken = token
	for _, namespace := range namespaces {
		result.Namespaces = append(result.Namespaces, [1]string{namespace.Name})
	}
	return result, nil
}

// IcebergCreateNamespaceHandler serves createNamespace.
func (s3a *S3ApiServer) IcebergCreateNamespaceHandler(r *s3Request) (any, error) {
	bucket, err := s3a.parseTableBucketARN(r.pathValue("prefix"))
	if err != nil {
		return nil, err
	}
	var request struct {
		Namespace  []string          `json:"namespace"`
		Properties map[string]string `json:"properties"`
	}
	if err := r.parseIcebergBody(&request); err != nil {
		return nil, err
	}
	name, err := newNamespaceName(request.Namespace)
	if err != nil {
		return nil, err
	}
	for property := range request.Properties {
		if property != ownerProperty {
			return nil, badRequest("The property " + property + " is not supported: a namespace can only have an owner.")
		}
	}
	namespace := &NamespaceMetadata{Name: name, ID: newUUID(), Created: time.Now().UTC(), Owner: request.Properties[ownerProperty]}
	if len(namespace.Owner) > maxOwner {
		return nil, badRequest("The owner is too long.")
	}
	if err := s3a.metadata.CreateNamespace(r.Context(), bucket, namespace); err != nil {
		return nil, err
	}
	return newIcebergNamespaceDescription(namespace), nil
}

// IcebergLoadNamespaceHandler serves loadNamespaceMetadata.
func (s3a *S3ApiServer) IcebergLoadNamespaceHandler(r *s3Request) (any, error) {
	bucket, name, err := s3a.icebergNamespace(r)
	if err != nil {
		return nil, err
	}
	namespace, err := s3a.metadata.GetNamespace(r.Context(), bucket, name)
	if err != nil {
		return nil, err
	}
	return newIcebergNamespaceDescription(namespace), nil
}

// IcebergNamespaceExistsHandler serves namespaceExists.
func (s3a *S3ApiServer) IcebergNamespaceExistsHandler(r *s3Request) (any, error) {
	_, err := s3a.IcebergLoadNamespaceHandler(r)
	return nil, err
}

// IcebergDropNamespaceHandler serves dropNamespace.
func (s3a *S3ApiServer) IcebergDropNamespaceHandler(r *s3Request) (any, error) {
	bucket, name, err := s3a.icebergNamespace(r)
	if err != nil {
		return nil, err
	}
	return nil, s3a.metadata.DeleteNamespace(r.Context(), bucket, name)
}
