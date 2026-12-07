# TV6-D10: Docker Compose 5 Backend Nodes + 5 PostgreSQL Độc Lập

## 1. Thông tin Task
- **Mã task:** `TV6-D10`
- **Vai trò:** TV6 (Docker + Monitor + Integration)
- **Tài liệu đối chiếu:**
  - `docs/specs/00-MASTER.md` (Bất biến 1–4: 5 Backend Nodes, 5 PostgreSQL độc lập, không shared DB)
  - `docs/specs/02-ARCHITECTURE.md` (§2 Topology cụm)
  - `docs/specs/08-DEPLOYMENT.md` (§2–§5 Docker Compose & Port Mapping)
- **Bằng chứng gốc D10:** [TV6-D10-result.log](file:///home/nguyenhuu/Hoc Tap/HTPT/railway-distributed-system/artifacts/evidence/D10/TV6-D10-result.log)

---

## 2. Cấu trúc Topology 5 Nodes + 5 DB Độc Lập
File Compose hiện hành:
- [docker/compose.dev.yml](file:///home/nguyenhuu/Hoc Tap/HTPT/railway-distributed-system/docker/compose.dev.yml) (chính thức dùng profile `--profile nodes` để chạy đủ 10 container: 5 `postgres-1..5` + 5 `backend-node-1..5`, mỗi node có volume `pgdata1..5` và DB riêng `railway_node1..5`).
- [docker/dev.yml](file:///home/nguyenhuu/Hoc Tap/HTPT/railway-distributed-system/docker/dev.yml) (bản compose được xác thực ban đầu ở D10).

| Node | Container | Client Port (Host:Container) | Raft Peer Port (Host:Container) | PostgreSQL Độc Lập | Host DB Port |
|------|-----------|------------------------------|----------------------------------|--------------------|--------------|
| `node-1` | `railway-backend-node-1` | `9101:9100` | `9201:9200` | `railway-postgres-1` (`railway_node1`) | `5433` |
| `node-2` | `railway-backend-node-2` | `9102:9100` | `9202:9200` | `railway-postgres-2` (`railway_node2`) | `5434` |
| `node-3` | `railway-backend-node-3` | `9103:9100` | `9203:9200` | `railway-postgres-3` (`railway_node3`) | `5435` |
| `node-4` | `railway-backend-node-4` | `9104:9100` | `9204:9200` | `railway-postgres-4` (`railway_node4`) | `5436` |
| `node-5` | `railway-backend-node-5` | `9105:9100` | `9205:9200` | `railway-postgres-5` (`railway_node5`) | `5437` |

---

## 3. Lệnh vận hành cụm 10 container (Docker Dev)
```bash
# Khởi động đủ 5 PostgreSQL 16 + 5 Backend Nodes
docker compose -f docker/compose.dev.yml --profile nodes up -d --build

# Kiểm tra trạng thái container
docker compose -f docker/compose.dev.yml --profile nodes ps

# Dừng cụm và dọn volume sạch
docker compose -f docker/compose.dev.yml --profile nodes down -v
```

---

## 4. Ranh giới trạng thái & Ghi chú trung thực
- Tại thời điểm chạy D10 trên máy Windows gốc ([TV6-D10-result.log](file:///home/nguyenhuu/Hoc Tap/HTPT/railway-distributed-system/artifacts/evidence/D10/TV6-D10-result.log)), file compose, 5 DB độc lập, 5 volume và bảng port mapping đều PASS; container runtime lúc đó ở trạng thái `NOT_RUN` do Docker Desktop chưa bật.
- Ở giai đoạn tổng kiểm tra sau khi hoàn thiện toàn cụm, cụm 10 container `docker/compose.dev.yml --profile nodes` đã được khởi động và kiểm thử E2E thực tế (5 Backend Nodes TCP + 5 PostgreSQL 16 thật) bao gồm bầu cử, đặt vé, hủy vé, tra cứu lịch sử, failover 4/5 & 3/5, mất quorum 2/5 và rejoin 5/5.
- Triển khai trên **6 laptop vật lý tách biệt** là bước nghiệm thu LAN riêng biệt (`NOT_RUN` trên môi trường 1 máy).
