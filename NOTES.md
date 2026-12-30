# Notes

Team: Shyngdal Narnar, Zharylkasyn Aisara

**How to run our image:**

Run the following commands from the repository directory after the image is published:

```powershell
$sha = git rev-parse HEAD
docker pull "ghcr.io/23r42e4fohvfur/cdc-lab2:$sha"
docker tag "ghcr.io/23r42e4fohvfur/cdc-lab2:$sha" lab2-node
docker compose up -d
docker compose ps
```

**One design decision and why:**

We used separate FIFO queues for each peer and background threads for message transmission. This allows nodes to respond immediately even during network failures. Message IDs prevent duplicate delivery, while vector clocks and dependency tracking preserve causal order. FIFO queues also ensure that snapshot markers do not overtake earlier money transfers.

**One bug we had, how we found it, and a link to the commit that fixed it:**

During Part 3, the second message contained an incorrect seen counter. We discovered that the receive handler still used the previous implementation. We corrected it by introducing pending messages and causal delivery, rebuilt the Docker containers, and verified that the messages appeared in the correct order.

Fix: https://github.com/23r42e4fohvfur/cdc-lab2/commit/97cd0ab
