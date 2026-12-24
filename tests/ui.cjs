const { chromium } = require("playwright-core");
const assert = require("node:assert/strict");
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || "/usr/bin/google-chrome",
    headless: true,
  });
  const page = await browser.newPage({
    viewport: { width: 1180, height: 840 },
  });
  page.setDefaultTimeout(15000);
  page.on("pageerror", (error) => console.error(error.message));
  try {
    await page.goto(process.env.UI_URL);
    await page.fill("#token", process.env.EVIDENCE_ADMIN_KEY);
    await page.click("#login button");
    await page.click("#upload");
    const name = "smoke_" + Date.now();
    await page.fill("#name", name);
    await page.setInputFiles("#file", "demo/places.csv");
    await page.click("#import .primary");
    await page.waitForFunction(
      (n) => document.querySelector("#title").textContent === n,
      name,
    );
    await page.selectOption("#field", "city");
    await page.fill("#question", "Mehr Hospital");
    await page.click("#search .primary");
    await page.waitForSelector(".answer");
    assert.equal(await page.textContent(".answer"), "Tehran [p1]");
    if (process.env.SCREENSHOT)
      await page.screenshot({ path: process.env.SCREENSHOT });
    await page.click("#upload");
    await page.fill("#name", name);
    await page.selectOption("#mode", "upsert");
    await page.setInputFiles("#file", {
      name: "patch.csv",
      mimeType: "text/csv",
      buffer: Buffer.from(
        "external_id,name,category,city\np1,Mehr Hospital,emergency medicine,Shiraz\n",
      ),
    });
    await page.click("#import .primary");
    await page.waitForFunction(() =>
      document.querySelector("#info").textContent.includes("v2"),
    );
    await page.selectOption("#field", "city");
    await page.fill("#question", "Mehr Hospital");
    await page.click("#search .primary");
    await page.waitForSelector(".answer");
    assert.equal(await page.textContent(".answer"), "Shiraz [p1]");
    await page.click("#lang");
    await page.waitForFunction(
      () =>
        document.dir === "rtl" &&
        document.querySelector("#results .answer") === null,
    );
    await page.fill("#question", "کلینیک نور");
    await page.click("#search .primary");
    await page.waitForSelector("article");
    assert.match(await page.textContent("article"), /کلینیک/);
    page.on("dialog", (dialog) => dialog.accept());
    await page.click("#manage button:last-child");
    await page.waitForSelector("#search", { state: "hidden" });
    await page.click("#logout");
    await page.fill("#token", process.env.EVIDENCE_KEY);
    await page.click("#login button");
    await page.waitForSelector("#workspace");
    assert.equal(await page.isVisible("#upload"), false);
    assert.equal(await page.locator("#datasets").getByText(name).count(), 0);
    console.log("Browser workflow passed");
  } catch (e) {
    console.error(
      await page.textContent("#progress"),
      await page.textContent("#status"),
    );
    throw e;
  } finally {
    await browser.close();
  }
})().catch((err) => {
  console.error(err.message);
  process.exitCode = 1;
});
