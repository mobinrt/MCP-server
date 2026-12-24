"use strict";
const $ = (id) => document.getElementById(id);
let key = "",
  catalog,
  selected,
  rtl = false,
  generation;
const t = (en, fa) => (rtl ? fa : en);
function el(tag, text, cls) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (cls) node.className = cls;
  return node;
}
function status(text, error = false) {
  $("status").textContent = text;
  $("status").classList.toggle("error", error);
}
async function request(path, body) {
  const res = await fetch("/api/" + path, {
    method: body === undefined ? "GET" : "POST",
    body,
    headers: { Authorization: "Bearer " + key },
    redirect: "error",
    cache: "no-store",
  });
  if (res.status === 401)
    throw Error(t("Check your access key.", "کلید دسترسی معتبر نیست."));
  const data = await res.json();
  if (!res.ok) throw Error(data.error);
  return data;
}
function action(text, fn) {
  const b = el("button", text);
  b.type = "button";
  b.onclick = async () => {
    b.disabled = true;
    try {
      await fn();
    } catch (e) {
      status(e.message, true);
    } finally {
      b.disabled = false;
    }
  };
  return b;
}
function optionList(id, options) {
  $(id).replaceChildren(
    ...options.map(([value, label]) => new Option(label, value)),
  );
}
function select(item) {
  selected = item;
  $("selected").hidden = !item;
  $("results").replaceChildren();
  for (const button of $("datasets").children)
    button.classList.toggle("active", button.dataset.name === item?.name);
  if (!item) {
    $("results").append(
      el("p", t("No datasets available.", "مجموعه‌ای در دسترس نیست.")),
    );
    return;
  }
  $("title").textContent = item.name;
  $("info").textContent = [
    item.records + " " + t("records", "ردیف"),
    "v" + item.generation,
    item.encoder?.split(":")[0] || t("Keywords", "واژه‌ها"),
    item.revision.slice(0, 12),
  ].join("  ·  ");
  $("manage").replaceChildren();
  if (catalog.admin && !item.archived) {
    for (const [op, label] of [
      [
        item.published ? "revoke" : "publish",
        item.published ? t("Make private", "خصوصی") : t("Publish", "انتشار"),
      ],
      ["archive", t("Archive", "بایگانی")],
    ]) {
      $("manage").append(
        action(label, async () => {
          if (!confirm(label + " · " + item.name + "?")) return;
          await request(
            op +
              "?" +
              new URLSearchParams({
                name: item.name,
                expected: item.generation,
              }),
            "",
          );
          await refresh();
        }),
      );
    }
  }
  $("search").hidden = !item.published || item.archived;
  const options = [["", t("None", "هیچ")], ...item.headers.map((x) => [x, x])];
  for (const id of ["filter", "field", "group"]) optionList(id, options);
  optionList("model", [
    ["extract", t("Source value", "مقدار اصلی")],
    ...Object.entries(catalog.models).flatMap(([v, names]) =>
      names.map((name) => [v + ":" + name, v + " · " + name]),
    ),
  ]);
  $("results").append(
    el(
      "p",
      item.archived
        ? t("Archived. Import a new snapshot to restore.", "بایگانی شده")
        : !item.published
          ? t("Publish to enable search.", "برای جستجو منتشر کنید.")
          : t(
              "Enter a question or apply a filter.",
              "پرسش یا فیلتر را وارد کنید.",
            ),
    ),
  );
}
async function refresh(prefer = selected?.name) {
  catalog = await request("catalog");
  $("login").hidden = true;
  $("workspace").hidden = false;
  $("logout").hidden = false;
  document
    .querySelectorAll(".admin")
    .forEach((x) => (x.hidden = !catalog.admin));
  $("total").textContent = catalog.datasets.length;
  $("datasets").replaceChildren();
  for (const item of catalog.datasets) {
    const button = action(item.name, () => select(item));
    button.dataset.name = item.name;
    button.append(
      el(
        "small",
        item.archived
          ? t("Archived", "بایگانی")
          : item.published
            ? item.records + " " + t("records", "ردیف")
            : t("Private", "خصوصی"),
      ),
    );
    $("datasets").append(button);
  }
  $("tools").replaceChildren();
  if (catalog.admin)
    for (const name of ["weather", "local_time"]) {
      const [audience, units] = catalog.tools[name] || ["remove", "celsius"];
      const choice = el("select", ""),
        unit = el("select", "");
      for (const v of ["remove", "reader", "privileged"])
        choice.add(new Option(v, v));
      for (const v of ["celsius", "fahrenheit"]) unit.add(new Option(v, v));
      choice.value = audience;
      unit.value = units;
      unit.hidden = name !== "weather";
      $("tools").append(
        el("label", name),
        choice,
        unit,
        action(t("Apply", "ثبت"), async () => {
          await request(
            "tool?" +
              new URLSearchParams({
                name,
                audience: choice.value,
                units: unit.value,
              }),
            "",
          );
          await refresh();
          status(t("Registry updated", "ابزارها به‌روز شدند"));
        }),
      );
    }
  select(
    catalog.datasets.find((d) => d.name === prefer) || catalog.datasets[0],
  );
  status("");
}
$("login").onsubmit = async (e) => {
  e.preventDefault();
  key = $("token").value;
  $("token").value = "";
  status(t("Connecting…", "در حال اتصال…"));
  try {
    await refresh();
  } catch (e) {
    key = "";
    status(e.message, true);
  }
};
$("logout").onclick = () => location.reload();
$("refresh").onclick = () => refresh().catch((e) => status(e.message, true));
$("lang").onclick = () => {
  rtl = !rtl;
  document.documentElement.dir = rtl ? "rtl" : "ltr";
  document.documentElement.lang = rtl ? "fa" : "en";
  $("lang").textContent = rtl ? "English" : "فارسی";
  for (const n of document.querySelectorAll("[data-fa]")) {
    n.dataset.en ??= n.textContent;
    n.textContent = t(n.dataset.en, n.dataset.fa);
  }
  $("question").placeholder = t(
    "Search in English or Persian…",
    $("question").dataset.placeholder,
  );
  if (key) refresh().catch((e) => status(e.message, true));
};
function warn() {
  const prior = catalog.datasets.find((i) => i.name === $("name").value);
  generation = prior?.generation || 0;
  $("warning").textContent = prior
    ? t("Editing generation ", "ویرایش نسخه ") +
      generation +
      ($("mode").value === "replace"
        ? t(". Missing rows will be removed.", "؛ ردیف‌های غایب حذف می‌شوند.")
        : "")
    : t("New dataset", "مجموعه جدید");
}
$("name").oninput = $("mode").onchange = warn;
$("upload").onclick = () => {
  $("import").reset();
  $("progress").textContent = "";
  warn();
  $("importer").showModal();
};
$("cancel").onclick = () => $("importer").close();
$("import").onsubmit = async (e) => {
  e.preventDefault();
  const button = e.submitter;
  button.disabled = true;
  const params = new URLSearchParams({
    name: $("name").value,
    expected: generation,
    key: $("key").value,
    mode: $("mode").value,
    private: $("private").checked,
  });
  $("progress").textContent = t("Validating and indexing…", "در حال پردازش…");
  try {
    const result = await request("upload?" + params, $("file").files[0]);
    $("importer").close();
    await refresh(result.name);
    status(t("Imported ", "ثبت شد ") + result.records);
  } catch (e) {
    $("progress").textContent = e.message;
  } finally {
    button.disabled = false;
  }
};
$("search").onsubmit = async (e) => {
  e.preventDefault();
  const item = selected,
    button = e.submitter;
  button.disabled = true;
  status("");
  const output = $("results");
  output.replaceChildren(el("p", t("Looking up sources…", "در حال جستجو…")));
  const val = (id) => $(id).value;
  try {
    const result = await request(
      "search",
      JSON.stringify({
        dataset: item.name,
        query: val("question"),
        method: val("method"),
        profile: val("model").split(":")[0],
        model: val("model").split(":").slice(1).join(":") || null,
        column: val("field") || null,
        operation: val("metric") || null,
        group_by: val("group") || null,
        filters: val("filter")
          ? [{ column: val("filter"), op: val("op"), value: val("value") }]
          : [],
      }),
    );
    if (selected !== item) return;
    output.replaceChildren();
    if (result.answer) output.append(el("div", result.answer, "answer"));
    const rows = result.hits || result.buckets;
    output.append(
      el(
        "p",
        rows.length
          ? item.name +
              " · " +
              result.revision.slice(0, 12) +
              " · " +
              (result.method || val("metric")) +
              (result.truncated ? " · top 50" : "")
          : t("No matching records.", "نتیجه‌ای یافت نشد."),
      ),
    );
    for (const row of rows) {
      const card = el("article", "", "record"),
        list = el("dl", "");
      if (row.external_id) card.append(el("b", "#" + row.external_id));
      for (const [field, value] of Object.entries(row.fields || row)) {
        const div = el("div", ""),
          dd = el("dd", value ?? "—");
        dd.dir = "auto";
        div.append(el("dt", field), dd);
        list.append(div);
      }
      card.append(list);
      output.append(card);
    }
  } catch (e) {
    output.replaceChildren(el("p", e.message, "error"));
  } finally {
    button.disabled = false;
  }
};

$("check").onclick = async () => {
  const [profile, ...name] = $("model").value.split(":");
  if (profile === "extract") {
    status(
      t(
        "Select a model first. Configure MODEL_URL and MODEL_NAME on the server.",
        "ابتدا مدل را در تنظیمات سرور فعال و انتخاب کنید.",
      ),
    );
    return;
  }
  $("check").disabled = true;
  try {
    const result = await request(
      "check?" + new URLSearchParams({ profile, model: name.join(":") }),
      "",
    );
    status(t("Connected · ", "متصل · ") + result.answer);
  } catch (e) {
    status(e.message, true);
  } finally {
    $("check").disabled = false;
  }
};
setInterval(async () => {
  if (!key || !catalog || document.hidden || $("importer").open) return;
  try {
    const next = await request("catalog");
    if (JSON.stringify(next) !== JSON.stringify(catalog)) await refresh();
  } catch (e) {
    status(e.message, true);
  }
}, 5000);
