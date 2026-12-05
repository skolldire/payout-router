FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
ARG TARGETARCH
ARG EMULATOR_RELEASE=1.0.1046
RUN case "$TARGETARCH" in arm64) arch=aarch64;; amd64) arch=x86_64;; *) exit 1;; esac && \
    case "$EMULATOR_RELEASE" in latest) package="latest/aws-emulator-${arch}.rpm";; \
      *) package="aws-emulator-${EMULATOR_RELEASE}-1-${arch}.rpm";; esac && \
    curl -fsSL "https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/$package" -o /tmp/emulator.rpm && \
    rpm -i /tmp/emulator.rpm && rm /tmp/emulator.rpm && mkdir -p /home/emulator && chown 1000 /home/emulator
USER 1000
ENV HOME=/home/emulator EMULATOR_BIND_ADDRESS=0.0.0.0
ENTRYPOINT ["aws-emulator"]
