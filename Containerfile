FROM registry.access.redhat.com/hi/go:1.27-fips-builder AS builder
WORKDIR /opt/app-root/src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -buildvcs=false -o /opt/app-root/src/kube-applier-gcp .

FROM registry.access.redhat.com/hi/static:latest

LABEL name="kube-applier-gcp" \
      com.redhat.component="kube-applier-gcp" \
      version="0.0.1" \
      release="1" \
      description="Kubernetes manifest applier for GCP HCP, reconciling Firestore Desire documents against Kubernetes." \
      io.k8s.description="Kubernetes manifest applier for GCP HCP, reconciling Firestore Desire documents against Kubernetes." \
      summary="kube-applier-gcp" \
      distribution-scope="private" \
      url="https://github.com/openshift-online/kube-applier-gcp" \
      vendor="Red Hat, Inc."

WORKDIR /app
COPY --from=builder --chown=65532:65532 /opt/app-root/src/kube-applier-gcp /app/kube-applier-gcp
USER 65532:65532
ENTRYPOINT ["/app/kube-applier-gcp"]
