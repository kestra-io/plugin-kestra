# MAVEN_REMOTE_TOKEN: Artifact Registry access token minted by the shared workflow's Maven proxy step
echo "$MAVEN_REMOTE_TOKEN" | docker login --username oauth2accesstoken --password-stdin europe-west1-docker.pkg.dev

KESTRA_IMAGE_VERSION=$(grep -oP '^kestraImageVersion=\K.*' gradle.properties)
docker pull europe-west1-docker.pkg.dev/kestra-host/docker/kestra-ee:v${KESTRA_IMAGE_VERSION}-no-plugins