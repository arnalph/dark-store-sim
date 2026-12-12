"use strict";

const $ = (selector) => document.querySelector(selector);
const api = async (path, options = {}) => {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const message = body.detail || `Request failed (${response.status})`;
    throw new Error(message);
  }
  return body;
};

let autoTimer = null;
let lastVersion = -1;
let lastEventId = 0;
let resetArmed = false;

function showError(message) {
  const banner = $("#error");
  banner.className = "error";
  banner.textContent = message;
  banner.hidden = false;
}

function showNotice(message) {
  const banner = $("#error");
  banner.className = "error success";
  banner.textContent = message;
  banner.hidden = false;
}

function clearError() {
  $("#error").hidden = true;
  $("#error").textContent = "";
}

function setConnection(online) {
  $("#connection").textContent = online ? "Connected" : "Offline";
  $("#connection").style.background = online ? "#ffffff20" : "#b9453c";
}

function drawBars(canvas, values, labelKey, valueKey, color = "#23734c") {
  const context = canvas.getContext("2d");
  const width = canvas.clientWidth || 500;
  const height = canvas.height;
  canvas.width = width * devicePixelRatio;
  canvas.height = height * devicePixelRatio;
  context.scale(devicePixelRatio, devicePixelRatio);
  context.clearRect(0, 0, width, height);
  if (!values.length) {
    context.fillStyle = "#64736a";
    context.fillText("No data yet", 12, 24);
    return;
  }
  const max = Math.max(1, ...values.map((item) => Number(item[valueKey] || 0)));
  const slot = width / values.length;
  values.forEach((item, index) => {
    const value = Number(item[valueKey] || 0);
    const barHeight = (height - 32) * value / max;
    const x = index * slot + 3;
    context.fillStyle = color;
    context.fillRect(x, height - 23 - barHeight, Math.max(2, slot - 6), barHeight);
    context.fillStyle = "#64736a";
    context.font = "10px system-ui";
    const label = String(item[labelKey]).slice(0, 9);
    context.fillText(label, x, height - 7);
  });
}

function renderGrid(data, pickers) {
  const grid = $("#warehouse-grid");
  grid.replaceChildren();
  grid.style.setProperty("--cols", data.cols);
  grid.style.gridTemplateRows = `repeat(${data.rows}, minmax(63px, auto))`;
  $("#grid-size").textContent = `${data.rows} rows × ${data.cols} columns`;
  const pickerLocations = new Map();
  pickers.forEach((picker) => {
    if (picker.row_idx === null || picker.col_idx === null) return;
    const key = `${picker.row_idx},${picker.col_idx}`;
    pickerLocations.set(key, [...(pickerLocations.get(key) || []), picker.picker_id]);
  });
  data.items.forEach((item) => {
    const cell = document.createElement("div");
    cell.className = `cell${item.is_cooler ? " cooler" : ""}`;
    cell.style.gridColumnStart = String(item.col_idx + 1);
    cell.style.gridRowStart = String(item.row_idx + 1);
    cell.title = `${item.sku_name}: ${item.stock}/${item.max_stock}`;
    const name = document.createElement("strong");
    name.textContent = item.sku_name;
    const stock = document.createElement("small");
    stock.textContent = `${item.stock} / ${item.max_stock} units`;
    cell.append(name, stock);
    if (item.is_cooler) {
      const badge = document.createElement("small");
      badge.textContent = "Cooler";
      cell.append(badge);
    }
    const stationed = pickerLocations.get(`${item.row_idx},${item.col_idx}`);
    if (stationed) {
      const badge = document.createElement("small");
      badge.className = "picker-badge";
      badge.textContent = `Picker ${stationed.join(", ")}`;
      cell.append(badge);
    }
    grid.append(cell);
  });
}

function renderHeatmap(element, cells, rows, cols) {
  element.replaceChildren();
  element.style.setProperty("--cols", cols);
  const max = Math.max(1, ...cells.map((cell) => cell.pick_count));
  for (let index = 0; index < rows * cols; index += 1) {
    const cell = cells[index] || { pick_count: 0 };
    const value = cell.pick_count || 0;
    const item = document.createElement("div");
    item.className = "heat-cell";
    item.title = `${value} picks`;
    item.style.background = `rgba(229, 155, 62, ${0.12 + 0.78 * value / max})`;
    item.textContent = value || "";
    element.append(item);
  }
}

function renderOrders(orders) {
  const body = $("#orders-body");
  body.replaceChildren();
  orders.forEach((order) => {
    const row = document.createElement("tr");
    [order.order_id, order.status, order.sku_count, Number(order.etc_s || 0).toFixed(1), order.delay_count, order.reason || "—"]
      .forEach((value) => {
        const cell = document.createElement("td");
        cell.textContent = value;
        row.append(cell);
      });
    body.append(row);
  });
}

function renderFeed(element, entries, describe) {
  element.replaceChildren();
  entries.slice().reverse().forEach((entry) => {
    const item = document.createElement("div");
    item.className = "feed-item";
    item.textContent = describe(entry);
    element.append(item);
  });
}

async function refresh(force = false) {
  const state = await api("/api/sim/state");
  setConnection(true);
  if (!force && state.state_version === lastVersion) return;
  lastVersion = state.state_version;
  $("#sim-time").textContent = `${Number(state.sim_t).toFixed(1)}s`;
  $("#pending-count").textContent = state.order_counts.pending;
  $("#picking-count").textContent = state.order_counts.picking;
  $("#completed-count").textContent = state.order_counts.completed;
  $("#failed-count").textContent = state.order_counts.failed;
  $("#mode").textContent = state.mode.toUpperCase();
  if (state.policy) {
    $("#sku-time").value = state.policy.sku_process_time;
    $("#row-penalty").value = state.policy.row_change_penalty;
    $("#restock-multiplier").value = state.policy.restock_delay_multiplier;
    $("#cooler-penalty").value = state.policy.cooler_row_constant;
    $("#backlog-threshold").value = state.policy.backlog_threshold_seconds;
  }

  const [inventory, orders, restocks, events, demand, kpis, heatmap] = await Promise.all([
    api("/api/inventory"),
    api("/api/orders?limit=100"),
    api("/api/restocks?limit=50"),
    api(`/api/events?after_id=${lastEventId}&limit=100`),
    api("/api/analytics/sku-demand"),
    api("/api/analytics/kpis"),
    api("/api/analytics/heatmap"),
  ]);
  renderGrid(inventory, state.pickers);
  renderOrders(orders.orders);
  renderFeed($("#restocks"), restocks.restocks, (item) => `Row ${item.row_idx} · +${item.units_restocked} units · t=${Number(item.triggered_sim_t).toFixed(1)}s`);
  renderFeed($("#events"), events.events, (item) => `#${item.event_id} · event ${item.event_code} · entity ${item.entity_id} · t=${Number(item.sim_t).toFixed(1)}s`);
  if (events.events.length) lastEventId = Math.max(lastEventId, ...events.events.map((item) => item.event_id));
  drawBars($("#sku-chart"), demand.sku_demand, "sku_name", "pick_count");
  drawBars($("#kpi-chart"), kpis.kpis, "minute_idx", "orders_completed", "#e59b3e");
  const before = heatmap.before_slotting || heatmap.cells;
  const after = heatmap.after_slotting || heatmap.cells;
  renderHeatmap($("#heat-before"), before, heatmap.rows, heatmap.cols);
  renderHeatmap($("#heat-after"), after, heatmap.rows, heatmap.cols);
}

async function perform(action) {
  clearError();
  try {
    await action();
    await refresh(true);
  } catch (error) {
    showError(error.message || "An unexpected error occurred.");
  }
}

$("#start").addEventListener("click", () => perform(async () => {
  await api("/api/sim/start", {
    method: "POST",
    body: JSON.stringify({
      seed: Number($("#seed").value),
      time_scale: Number($("#time-scale").value),
    }),
  });
  lastEventId = 0;
}));
$("#step").addEventListener("click", () => perform(() => api("/api/sim/step", {
  method: "POST",
  body: JSON.stringify({ max_events: 50 }),
})));
$("#stop").addEventListener("click", () => perform(() => api("/api/sim/stop", { method: "POST" })));
$("#auto").addEventListener("click", () => {
  if (autoTimer) {
    clearInterval(autoTimer);
    autoTimer = null;
    $("#auto").textContent = "Auto-Step: Off";
    return;
  }
  $("#auto").textContent = "Auto-Step: On";
  autoTimer = setInterval(() => {
    perform(() => api("/api/sim/step", {
      method: "POST",
      body: JSON.stringify({ max_events: 50 }),
    }));
  }, 700);
});
$("#save-policy").addEventListener("click", () => perform(() => api("/api/policy", {
  method: "PUT",
  body: JSON.stringify({
    sku_process_time: Number($("#sku-time").value),
    row_change_penalty: Number($("#row-penalty").value),
    restock_delay_multiplier: Number($("#restock-multiplier").value),
    cooler_row_constant: Number($("#cooler-penalty").value),
    backlog_threshold_seconds: Number($("#backlog-threshold").value),
  }),
})));
$("#reset").addEventListener("click", () => {
  resetArmed = true;
  $("#confirm-reset").hidden = false;
  $("#reset").textContent = "Reset pending confirmation";
});
$("#confirm-reset").addEventListener("click", () => perform(async () => {
  if (!resetArmed) throw new Error("Arm reset before confirming.");
  await api("/api/admin/reset", {
    method: "POST",
    body: JSON.stringify({ confirm: true }),
  });
  resetArmed = false;
  $("#confirm-reset").hidden = true;
  $("#reset").textContent = "Reset database";
  lastEventId = 0;
}));
$("#export").addEventListener("click", () => perform(async () => {
  const result = await api("/api/exports/parquet", {
    method: "POST",
    body: JSON.stringify({}),
  });
  showNotice(`Exported ${result.rows_exported} rows to ${result.path}`);
}));
$("#optimize").addEventListener("click", () => perform(async () => {
  const result = await api("/api/slotting/optimize", {
    method: "POST",
    body: JSON.stringify({}),
  });
  $("#slotting-result").textContent = `${result.efficiency_gain.toFixed(1)}% travel reduction (${result.before_travel} → ${result.after_travel})`;
}));
$("#refresh").addEventListener("click", () => perform(() => Promise.resolve()));

api("/health")
  .then(() => refresh(true))
  .catch((error) => {
    setConnection(false);
    showError(error.message);
  });
