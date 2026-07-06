# Axon — Cómo arrancar (léeme primero)

Guía directa para levantar todo desde un clone limpio. Probado en macOS (zsh) y Linux.

> Nota zsh (macOS): **no pegues líneas con comentarios `#` al final** — zsh
> interactivo no los trata como comentario. Los bloques de abajo van sin comentarios.

---

## 0. Requisitos

- **Rust** (rustup). Para la parte básica sirve cualquier stable reciente.
  Para la feature de clustering NATS necesitas **Rust ≥ 1.85** (el repo ya lo fija
  en `runtime-rust/rust-toolchain.toml = "stable"`, así usa tu stable instalada).
- **Python 3.10+**.
- (Opcional, solo NATS multi-nodo) **Docker** para levantar un servidor NATS.

Si el puerto 8080 queda ocupado por una corrida vieja:

```
lsof -ti tcp:8080 | xargs kill -9
```

---

## 1. Probar que todo compila y pasa (sin levantar nada)

Rust:

```
cd runtime-rust
cargo test
```

Python (SDK):

```
cd workers-python
pip install -e ".[dev]"
python -m pytest -q
```

Esperado: Rust ~45 tests + 3 de integración en verde; Python 24 en verde.

Solo el service mesh (rápido, no toca puertos):

```
cd runtime-rust
cargo test mesh
```

---

## 2. El ejemplo completo con dashboard en vivo (lo más vistoso)

Una mesa de soporte multi-tenant: runtime + 3 workers de triage (un grupo que se
reparte la carga) + 1 auditor + un dashboard web.

```
cd examples/support-desk
./run.sh
```

`run.sh` compila el runtime, instala el SDK si falta, y levanta todo. Luego abre:

```
http://127.0.0.1:8090/dashboard.html
```

En el dashboard, dale a **▶ Simulate traffic**: ves tickets entrando, la carga
balanceándose entre triage-1/2/3, presencia de workers (puntos verdes) y, con
**Send failing**, el panel de dead-letters. Para parar:

```
./stop.sh
```

Desde la terminal también podés mandar uno:

```
CUSTOMER_TOKEN=cust-acme python3 client.py "I was charged twice this month"
```

---

## 3. Correr el runtime a mano + un worker propio

Runtime (una terminal):

```
cd runtime-rust
AXON_AUTH_TOKEN=devsecret AXON_HOST=127.0.0.1 AXON_PORT=8080 cargo run
```

Tu worker (otra terminal): copia la plantilla y edita `app.py`.

```
cp -r examples/python-worker mi-app
cd mi-app
pip install -e ../workers-python
AXON_AUTH_TOKEN=devsecret AXON_WS_URL=ws://127.0.0.1:8080/ws python3 -m axon_worker.app --app app:worker
```

Detalle completo en `QUICKSTART.md`.

---

## 4. Service mesh — canary (routing ponderado por subsets)

Con el runtime corriendo (paso 3), en otra terminal:

```
python3 - <<'PY'
import asyncio, json, websockets
U="ws://127.0.0.1:8080/ws?token=devsecret"
async def conn(u):
    try: return await websockets.connect(u, additional_headers={})
    except TypeError: return await websockets.connect(u)
async def main():
    v1=await conn(U); v2=await conn(U)
    await v1.send(json.dumps({"topic":"sys.join_group","group":"svc","subset":"v1"}))
    await v2.send(json.dumps({"topic":"sys.join_group","group":"svc","subset":"v2"}))
    admin=await conn(U)
    await admin.send(json.dumps({"topic":"sys.mesh_route","service":"svc","weights":{"v1":80,"v2":20}}))
    await asyncio.sleep(0.4)
    pub=await conn(U)
    for _ in range(100):
        await pub.send(json.dumps({"topic":"job","payload":{}})); await asyncio.sleep(0.003)
    await asyncio.sleep(0.6)
    async def drain(ws):
        n=0
        while True:
            try: ev=json.loads(await asyncio.wait_for(ws.recv(),0.3))
            except asyncio.TimeoutError: break
            if ev.get("topic")=="job": n+=1
        return n
    c1=await drain(v1); c2=await drain(v2)
    print(f"v1={c1}  v2={c2}  total={c1+c2}")
    print("PASS" if c1+c2==100 and 70<=c1<=90 else "FAIL")
asyncio.run(main())
PY
```

Esperado: `v1=80  v2=20  total=100  PASS`. Cambia los pesos y re-corre para mover
el canary en vivo. Más en `docs/service-mesh.md`.

---

## 5. Clustering multi-nodo con NATS (requiere Rust ≥ 1.85)

Levanta NATS y dos runtimes contra él, y verifica entrega cross-nodo:

```
docker compose -f infra/docker-compose.yml up nats
```

En otra terminal:

```
./scripts/verify-nats.sh
```

Esperado: `RESULT: PASS cross-node delivery`. Detalles en `docs/nats-clustering.md`.

---

## Mapa del repo

- `runtime-rust/`   — el runtime (gateway + registro + mesh + transporte NATS)
- `workers-python/` — el SDK de workers (`axon_worker`)
- `examples/`       — support-desk (dashboard), agent-worker, python-worker, embed-rust
- `docs/`           — arquitectura, escalado, nats-clustering, service-mesh, integraciones
- `scripts/`        — run/stop/test/format/verify-nats
- `QUICKSTART.md`   — guía extendida de desarrollo
- `CHANGELOG.md`    — todo lo que se fue agregando

## Problemas comunes

- **`Address already in use` (puerto 8080):** `lsof -ti tcp:8080 | xargs kill -9`
  (o `pkill -9 -f axon-runtime`). El ejemplo `run.sh` ya limpia solo; `cargo run` no.
- **`edition2024` / `requires rustc 1.8x` al compilar `--features nats`:** tu
  toolchain es vieja. Pon `channel = "stable"` en `runtime-rust/rust-toolchain.toml`.
- **`extra_headers` / websockets:** el SDK y los scripts ya soportan websockets
  12 y 14+. Si escribís tu propio cliente, usá `additional_headers` (v14+).
- **zsh y `#`:** no pegues comentarios al final de las líneas.
