# Korral

[Web](https://alejandrosanchezacosta.com/korral/) · el binario y el módulo de Go se llaman `gpu-scheduler`.

Plugin out-of-tree para el scheduler framework de Kubernetes que coloca trabajos
de entrenamiento con GPUs: gangs completos, racks, cuotas por equipo y reservas
contra la inanición. Es un MVP probado con un API server real y **nodos
simulados**; no se ha ejecutado sobre GPUs físicas.

## Qué aporta frente a Kubernetes 1.37

El gang scheduling ya existe in-tree, tras feature gates. Este plugin se apoya en
él (`PodGroup`, `scheduling.k8s.io/v1beta1`) y añade:

| | In-tree 1.37.4 | Este plugin |
|---|---|---|
| Gang todo o nada | Sí | Usa el in-tree |
| Topología de racks | Obligatoria o nada | También preferida: el menor número de racks posible |
| Orden de la cola | Prioridad y antigüedad | Prioridad y reparto ponderado entre equipos |
| Límite de GPUs | `ResourceQuota` rechaza al crear | El trabajo espera en cola hasta que hay cuota |
| Gang grande que nunca entra | Sin protección | Reserva nodos tras una espera configurable |

## Resultados

512 GPUs simuladas (8 racks × 8 nodos × 8 GPUs), la misma carga para todas las
variantes y tres semillas. Cada celda es la media (mínimo–máximo).

- `default`: kube-scheduler de fábrica, sin gang scheduling.
- `gang`: con los feature gates de gang y topología.
- `gang-packed`: además, puntúa para llenar nodos (`MostAllocated`).
- `gang-packed-rack`: además, exige un solo rack a los gangs que caben en uno.
- `plugin-noreserve` y `plugin`: este plugin, sin y con reservas (a los 20 s).

### Carga 1,1 (240 trabajos)

| | default | gang | gang-packed | gang-packed-rack | plugin-noreserve | plugin |
|---|---:|---:|---:|---:|---:|---:|
| Utilización útil (%) | 45.4 (23.7–70.3) | 77.2 (72.3–81.9) | 80.7 (75.6–86.2) | 75.8 (71.6–83.0) | 80.0 (74.7–85.4) | 77.0 (72.9–81.6) |
| GPUs asignadas (%) | 86.1 (78.3–93.5) | 77.2 (72.3–81.9) | 80.7 (75.6–86.2) | 75.8 (71.6–83.0) | 80.0 (74.7–85.4) | 77.0 (73.0–81.7) |
| Trabajos sin terminar | 74 (29–114) | 0 | 0 | 0 | 0 | 0 |
| Espera media (s) | 56.7 (23.9–87.7) | 2.5 (1.6–3.0) | 2.3 (1.6–2.7) | 4.0 (2.9–5.2) | 2.4 (1.8–3.0) | 2.9 (1.7–3.9) |
| Espera máxima (s) | 204.0 (189.4–224.1) | 74.7 (69.7–84.7) | 49.4 (29.8–64.4) | 79.1 (67.2–90.4) | 69.4 (59.5–74.6) | 48.1 (37.2–53.9) |
| Gangs en un solo rack (%) | 7 (2–13) | 5 (3–6) | 6 (5–7) | 100 | 79 (77–82) | 81 (76–85) |

### Carga 1,5, saturado (400 trabajos)

Añadido después de ver el primer escenario, porque con carga 1,1 apenas se
formaba cola. Se omite `default`, que ya se interbloqueaba antes.

| | gang | gang-packed | gang-packed-rack | plugin-noreserve | plugin |
|---|---:|---:|---:|---:|---:|
| Utilización útil (%) | 85.0 (80.3–88.5) | 88.5 (84.9–92.1) | 81.7 (79.7–82.8) | 88.4 (83.6–92.6) | 80.0 (77.0–82.3) |
| Makespan (s) | 242 (221–259) | 228 (219–236) | 248 (237–259) | 218 (211–224) | 252 (236–260) |
| Espera media (s) | 9.0 (8.6–9.3) | 8.1 (7.6–8.5) | 12.7 (12.0–13.1) | 7.8 (7.6–8.0) | 12.1 (11.2–13.2) |
| Espera máxima (s) | 149.9 (134.8–170.4) | 156.2 (144.9–169.2) | 202.0 (196.2–211.0) | 147.9 (139.7–154.3) | 120.3 (113.3–131.9) |
| Espera media, ≥64 GPUs (s) | 54.9 (51.1–62.0) | 49.0 (47.8–51.2) | 90.9 (86.0–97.1) | 46.7 (44.4–49.3) | 59.2 (53.9–62.8) |
| Espera media, equipo grande (s) | 9.7 (8.9–10.2) | 8.2 (6.7–9.4) | 13.9 (13.4–14.8) | 8.5 (7.4–9.0) | 13.0 (11.3–14.3) |
| Espera media, equipo pequeño (s) | 7.4 (5.7–9.5) | 7.6 (4.9–9.7) | 10.1 (8.8–12.1) | 6.2 (4.2–8.7) | 10.1 (6.5–13.1) |
| Gangs en un solo rack (%) | 5 (4–6) | 6 (3–9) | 100 | 55 (50–59) | 61 (59–66) |

### Rendimiento del scheduler

1000 nodos y 6000 pods en 1500 gangs ya en cola. **Una sola ejecución** por variante.

| Variante | Segundos | Pods/s | CPU (s) |
|---|---:|---:|---:|
| default | 5.8 | 1038 | 26.8 |
| gang | 21.9 | 274 | 43.9 |
| gang-packed | 22.8 | 264 | 50.6 |
| gang-packed-rack | 42.9 | 140 | 88.2 |
| plugin-noreserve | 30.4 | 198 | 65.1 |
| plugin | 30.6 | 196 | 66.6 |

### Conclusiones

**A favor**

- El scheduler de fábrica se interbloquea: asigna el 86 % de las GPUs pero solo
  el 45 % hace trabajo útil. Ese problema lo resuelve el gang scheduling
  in-tree, no este plugin.
- Sin reservas, el plugin iguala en utilización a la mejor variante in-tree y
  deja en un solo rack el 55–79 % de los gangs que caben en uno, frente al 6 %.
- Exigir el rack in-tree llega al 100 %, pero en saturación cuesta 7 puntos de
  utilización y casi duplica la espera de los gangs grandes.

**En contra**

- El plugin no mejora la utilización de `gang-packed`: la iguala.
- La reserva sale cara. En saturación baja la espera máxima de 148 a 120 s, pero
  resta 8 puntos de utilización y sube la espera media de 7,8 a 12,1 s, también
  la de los gangs grandes. Los nodos reservados quedan parados porque no se
  conoce la duración de los trabajos y no se pueden rellenar con otros cortos.
- Coloca un 25 % menos de pods por segundo que `gang-packed`.
- El reparto entre equipos no queda demostrado: las diferencias entre variantes
  caen dentro de la variación entre semillas. Solo lo cubren tests unitarios.

Recomendación: empezar con `reserveAfter: 0s` y activar la reserva solo si hay
inanición real, con un valor muy superior a la duración típica de un trabajo.

### Qué no demuestran estos números

- Los nodos son de KWOK: no hay kubelet, red ni GPUs. No se mide cuánto acelera
  un entrenamiento por estar en un solo rack.
- El tiempo está comprimido (trabajos de 4 a 40 s) y el backoff se fija en 1 s
  para todas las variantes, cuando el máximo de fábrica es 10 s.
- La carga es sintética y tres semillas son pocas para diferencias pequeñas.
- No se ha comparado con Kueue, Volcano ni KAI.

## Cómo funciona

- `pkg/planner`: planificador puro, sin dependencias de Kubernetes. Propone los
  conjuntos de nodos que usan menos racks y dejan menos GPUs sueltas.
- `pkg/gpusched`: los puntos de extensión.
  - **PlacementGenerate / PlacementScore** proponen y ordenan los candidatos. El
    clúster entero siempre es el último, para no rechazar un gang que cabría.
  - **PreFilter / Filter** aplican la cuota, contada desde el snapshot, y las
    reservas. La preemption tiene en cuenta ambas.
  - **QueueSort** ordena por prioridad, reparto entre equipos y antigüedad.
  - **Score** llena nodos empezados y aleja de las GPUs a los pods que no las piden.

Un equipo es un conjunto de namespaces. El estado se reconstruye tras un
reinicio: cuotas desde los pods y reservas desde la antigüedad del `PodGroup`.

### Un fallo in-tree que condiciona el diseño

En 1.37.4, si `PlacementGenerate` devuelve `Unschedulable`, ningún pod llega a
PreFilter, `DynamicResources` no encuentra su estado en `PodGroupPostFilter` y
devuelve un error, y `DefaultPreemption` no se ejecuta. Por eso el generador
nunca rechaza por falta de sitio o de cuota: lo hace `Filter`.

## Límites conocidos

- Depende de gates que no vienen activados: `GenericWorkload` (beta) y
  `TopologyAwareWorkloadScheduling` (alpha). Sin ellos no arranca.
- Cuenta GPUs por nodo. La GPU concreta la asigna kubelet; la topología dentro
  del nodo exigiría DRA.
- No usa el batching del framework, que se saltaría cuotas y reservas.
- La cuota es un tope fijo: no se presta entre equipos.
- Hay una sola reserva a la vez, solo para `PodGroup` y solo por falta de GPUs.
- Un trabajo borrado antes de ejecutarse sigue contando en el turno de su equipo.
- Cambiar los equipos exige reiniciar. No hay métricas de Prometheus propias.

## Uso

Requiere Go 1.26 o superior, Docker y `kwok`/`kwokctl` v0.8.0 en `bin/`
([descargas](https://github.com/kubernetes-sigs/kwok/releases/tag/v0.8.0)).

```sh
go build -o bin/gpu-scheduler ./cmd/gpu-scheduler
go build -o bin/bench ./cmd/bench

go test -race ./pkg/...
hack/cluster.sh up
go test -tags e2e -v -count=1 -timeout 15m ./test/e2e

bin/bench run                  # unos 50 min
bin/bench scale
bin/bench run -out results/saturated -load 1.5 -jobs 400 \
  -variants gang,gang-packed,gang-packed-rack,plugin-noreserve,plugin   # 1 h
bin/bench report               # tabla completa; -out para el otro escenario
hack/cluster.sh down
```

Los e2e incluyen matar el scheduler con `kill -9` a mitad de carga. Los datos en
bruto están en `results/`. La configuración del plugin, en `config/plugin.yaml`.

Versiones: Kubernetes 1.37.4 (`k8s.io/*` v0.37.4) y KWOK v0.8.0. Las interfaces
de placement son recientes: subir de versión exige revisar el plugin.

## Licencia

[Apache 2.0](LICENSE). La fuente Inter de la web tiene su propia licencia: [SIL OFL 1.1](docs/Inter-LICENSE.txt).
