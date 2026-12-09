#!/bin/bash
# Usage: ./compare.sh <floci image> [load options]   e.g. ./compare.sh floci/floci:2.6.0 --clients 8 --ops 100 --copies 5
# The namespace keeps its startup sweep away from the stack's own floci containers.
# Starts a scratch floci from the image on port 4599, creates a Redshift cluster, runs the load through the proxy, removes all.
set -u
cd "$(dirname "$0")"
image=$1; shift
name=floci-loadtest
export PGPASSWORD=Loadtest1
# Only this script's floci and the containers it started in its namespace.
cleanup() {
  docker rm -f $name >/dev/null 2>&1
  docker ps -aq --filter label=floci_namespace=loadtest | xargs -r docker rm -f >/dev/null 2>&1
}
trap cleanup EXIT
cleanup

docker run -d --name $name -p 127.0.0.1:4599:4566 -e FLOCI_DOCKER_RESOURCE_NAMESPACE=loadtest -v /var/run/docker.sock:/var/run/docker.sock "$image" >/dev/null
aws() { docker run --rm --net host -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=eu-west-1 amazon/aws-cli --endpoint-url http://localhost:4599 "$@"; }
until curl -sf -o /dev/null http://localhost:4599/_floci/health || curl -s -o /dev/null http://localhost:4599/; do sleep 1; done

aws iam create-role --role-name loadtest --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"redshift.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
aws redshift create-cluster --iam-roles arn:aws:iam::000000000000:role/loadtest --cluster-identifier loadtest --node-type dc2.large --master-username admin --master-user-password $PGPASSWORD --db-name dev --cluster-type single-node >/dev/null
for _ in $(seq 60); do
  read -r status host port < <(aws redshift describe-clusters --cluster-identifier loadtest --query 'Clusters[0].[ClusterStatus,Endpoint.Address,Endpoint.Port]' --output text)
  [ "$status" = available ] && break; sleep 2
done
echo "image=$image cluster=$status proxy=$host:$port"
./run.sh --host "$host" --port "$port" --label "$image" --s3-endpoint http://localhost:4599 "$@"
