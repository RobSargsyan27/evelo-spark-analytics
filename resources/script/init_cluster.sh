#!/bin/sh

docker compose up -d worker1 worker2 worker3
for container in hadoop-worker1 hadoop-worker2 hadoop-worker3; do
  echo "Waiting for $container to be ready..."
  while ! docker exec "$container" sh -c "echo OK" >/dev/null 2>&1; do
    sleep 1
  done
done

ssh-keygen -t rsa -b 4096 -f ~/.ssh/id_rsa -N "" -q <<< y
cat ~/.ssh/id_rsa.pub | docker exec -i hadoop-worker1 sh -c 'mkdir -p /root/.ssh && cat >> /root/.ssh/authorized_keys'
cat ~/.ssh/id_rsa.pub | docker exec -i hadoop-worker2 sh -c 'mkdir -p /root/.ssh && cat >> /root/.ssh/authorized_keys'
cat ~/.ssh/id_rsa.pub | docker exec -i hadoop-worker3 sh -c 'mkdir -p /root/.ssh && cat >> /root/.ssh/authorized_keys'

hdfs --daemon start namenode
docker exec hadoop-worker1 /usr/local/hadoop/bin/hdfs --daemon start datanode
docker exec hadoop-worker2 /usr/local/hadoop/bin/hdfs --daemon start datanode
docker exec hadoop-worker3 /usr/local/hadoop/bin/hdfs --daemon start datanode

yarn --daemon start resourcemanager
docker exec hadoop-worker1 /usr/local/hadoop/bin/yarn --daemon start nodemanager
docker exec hadoop-worker2 /usr/local/hadoop/bin/yarn --daemon start nodemanager
docker exec hadoop-worker3 /usr/local/hadoop/bin/yarn --daemon start nodemanager