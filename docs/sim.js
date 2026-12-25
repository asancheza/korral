"use strict";

// Simplified model: 8 racks x 8 nodes x 2 slots of 4 GPUs. Digits are used slots per node.
const cluster = ["21222122", "22122212", "10110012", "22212221", "00100010", "12222122", "21122221", "22221212"];
const free = cluster.flatMap((nodes, rack) => [...nodes].map((used, node) => ({ rack, node, free: 2 - Number(used) })));

const sum = (nodes) => nodes.reduce((total, node) => total + node.free, 0);
const inRack = (rack) => free.filter((node) => node.rack === rack);

function fillNodes(nodes, pods) {
  const placed = [];
  for (const node of [...nodes].sort((a, b) => a.free - b.free)) {
    for (let slot = 0; slot < node.free && placed.length < pods; slot++) placed.push(node);
  }
  return placed;
}

function chooseRacks(pods) {
  const racks = cluster.map((_, rack) => ({ rack, free: sum(inRack(rack)) })).sort((a, b) => a.free - b.free);
  const single = racks.find((rack) => rack.free >= pods);
  if (single) return [single.rack];
  const chosen = [];
  let missing = pods;
  while (missing > 0) {
    const rack = racks.find((candidate) => candidate.free >= missing) || racks.at(-1);
    racks.splice(racks.indexOf(rack), 1);
    chosen.push(rack.rack);
    missing -= rack.free;
  }
  return chosen;
}

const strategies = {
  packed: (pods) => fillNodes(free, pods),
  korral: (pods) => {
    const placed = [];
    for (const rack of chooseRacks(pods)) placed.push(...fillNodes(inRack(rack), pods - placed.length));
    return placed;
  },
};

function draw(name, pods) {
  const placed = strategies[name](pods);
  const hit = new Set(placed.map((node) => node.rack));
  const racks = cluster.map((nodes, rack) => {
    const box = document.createElement("div");
    box.className = hit.has(rack) ? "sim-rack hit" : "sim-rack";
    [...nodes].forEach((used, index) => {
      const row = document.createElement("div");
      row.className = "sim-node";
      const jobs = placed.filter((node) => node.rack === rack && node.node === index).length;
      for (let slot = 0; slot < 2; slot++) {
        const cell = document.createElement("i");
        if (slot < Number(used)) cell.className = "used";
        else if (slot < Number(used) + jobs) cell.className = "job";
        row.append(cell);
      }
      box.append(row);
    });
    const label = document.createElement("b");
    label.textContent = `r${rack + 1}`;
    box.append(label);
    return box;
  });
  document.getElementById(`sim-${name}`).replaceChildren(...racks);
  document.getElementById(`count-${name}`).textContent = `${hit.size} ${hit.size === 1 ? "rack" : "racks"}`;
}

const sizes = [...document.querySelectorAll("[data-pods]")];
function select(button) {
  for (const other of sizes) other.setAttribute("aria-pressed", String(other === button));
  for (const name of Object.keys(strategies)) draw(name, Number(button.dataset.pods));
}
for (const button of sizes) button.addEventListener("click", () => select(button));
select(sizes[1]);
