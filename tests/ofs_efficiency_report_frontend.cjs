// Fictional local preview only. Pass the Playwright package path if it is not local.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {chromium} = require(process.argv[2] || 'playwright');

(async () => {
    const browser = await chromium.launch({headless: true, channel: 'chrome'});
    const page = await browser.newPage({viewport: {width: 1440, height: 1000}});
    await page.emulateMedia({reducedMotion: 'reduce'});
    const errors = [], starts = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('dialog', dialog => dialog.accept());
    page.on('request', request => {
        assert.equal(new URL(request.url()).hostname, '127.0.0.1');
        if (request.method() === 'POST' && request.url().endsWith('/iniciar')) starts.push(request.postDataJSON());
    });
    const base = 'http://127.0.0.1:5098/ofs';
    const report = base + '/relatorios/eficiencia-operacional';
    const output = path.resolve(__dirname, '../.impeccable/review/efficiency');
    const artifacts = path.resolve(__dirname, '../temp_uploads/efficiency-qa');
    fs.mkdirSync(output, {recursive: true}); fs.mkdirSync(artifacts, {recursive: true});
    const fields = scope => page.locator(`[data-fields-scope="${scope}"] input[name="fields"]`);
    const start = page.getByRole('button', {name: 'Iniciar extração', exact: true});
    const toast = page.locator('.toast-persistent');
    const capture = async filename => {
        await page.evaluate(() => window.scrollTo(0, 0));
        await page.screenshot({path: path.join(output, filename), fullPage: true});
    };
    const waitGone = async job => {
        // Keepalive/beacon responses may no longer be attached to the old page.
        for (let attempt = 0; attempt < 50; attempt++) {
            const status = await page.request.get(`${report}/status/${job}`);
            if (status.status() === 404) return;
            await new Promise(resolve => setTimeout(resolve, 100));
        }
        assert.fail('Abandoned report is still accessible');
    };
    async function extract() {
        const pending = page.waitForResponse(response => response.url().endsWith('/iniciar') && response.status() === 202);
        await start.click();
        return (await (await pending).json()).jobId;
    }
    try {
        await page.goto(base + '/fixture-session');
        assert.equal(await page.locator('.report-entry-card').count(), 4);
        await page.getByRole('link', {name: 'Abrir Termômetro'}).click();
        await page.getByRole('heading', {name: 'Relatório do Termômetro do Cliente', exact: true}).waitFor();
        await page.getByText('15 campos fixos', {exact: true}).waitFor();
        await page.getByRole('link', {name: 'Voltar para relatórios'}).click();
        // Reproduce the user's old cached field cards served with the new JS.
        await page.route('**/relatorios/eficiencia-operacional', async route => {
            const response = await route.fetch();
            const html = (await response.text()).replace(/<input type="checkbox" name="fields"[^>]*>/g, '');
            await route.fulfill({response, body: html});
        });
        await page.getByRole('link', {name: 'Abrir Eficiência Operacional'}).click();
        await page.locator('#efficiencyError').filter({hasText: 'página está desatualizada'}).waitFor();
        assert.ok(await start.isDisabled());
        assert.equal(await page.locator('input[name="fields"]').count(), 0);
        await page.unroute('**/relatorios/eficiencia-operacional');
        await page.goto(base + '/relatorios');
        await page.getByRole('link', {name: 'Abrir Eficiência Operacional'}).click();
        assert.equal(await page.locator('link[href$="css/relatorios.css"]').count(), 1);
        assert.equal(await page.locator('input[name="resources"], input[name="statuses"]').count(), 0);
        assert.ok(await start.isDisabled());
        await page.getByRole('button', {name: 'Selecionar Casa Cliente'}).click();
        assert.equal(await page.locator('input[name="activityTypes"]:checked').count(), 9);
        assert.ok(await page.locator('#group-b2b_helix').isVisible());
        assert.equal(await fields('customer_home').count(), 25);
        assert.equal(await page.locator('[data-fields-scope="customer_home"] input:checked').count(), 25);
        for (const code of ['XA_CLI_ATRI', 'XA_SCO_PRI_ATRI']) {
            assert.ok(await fields('customer_home').and(page.locator(`input[value="${code}"]`)).isChecked());
            assert.equal(await fields('redes').and(page.locator(`input[value="${code}"]`)).count(), 0);
        }
        await page.getByRole('button', {name: 'Limpar seleção'}).click();
        assert.ok(await start.isDisabled());
        await page.locator('input[value="SUP_HLX"]').check();
        assert.ok(await start.isEnabled());
        await page.getByRole('button', {name: 'Desmarcar tudo', exact: true}).click();
        assert.ok(await start.isDisabled());
        assert.equal(await page.locator('[data-fields-scope="customer_home"] input:checked').count(), 0);
        await page.getByRole('button', {name: 'Selecionar tudo', exact: true}).click();
        assert.equal(await page.locator('[data-fields-scope="customer_home"] input:checked').count(), 25);
        await page.locator('[data-fields-scope="customer_home"] input[value="XA_TSK_NOT"]').uncheck();
        await page.locator('[data-fields-scope="customer_home"] input[value="XA_TSK_NOT"]').check();
        await page.getByRole('button', {name: 'Selecionar Redes'}).click();
        assert.equal(await fields('redes').count(), 22);
        assert.equal(await page.locator('[data-fields-scope="redes"] input:checked').count(), 22);
        assert.ok(await page.locator('[data-fields-scope="redes"] input[value="XA_PRO_COD_SAP"]').isVisible());
        await page.getByRole('button', {name: 'Selecionar Casa Cliente'}).click();
        await page.mouse.move(0, 0);
        await capture('desktop.png');

        // Pick just two output columns; activity type coverage is unchanged.
        await page.getByRole('button', {name: 'Desmarcar tudo', exact: true}).click();
        await page.locator('[data-fields-scope="customer_home"] input[value="activityId"]').check();
        await page.locator('[data-fields-scope="customer_home"] input[value="resourceName"]').check();
        const first = await extract();
        await page.locator(`#toast-job-${first}`).waitFor();
        assert.ok(await start.isEnabled(), 'New extraction is available after completion, like the old report');
        assert.deepEqual(starts.at(-1).fields.sort(), ['activityId', 'resourceName']);
        assert.deepEqual(Object.keys(starts.at(-1)).sort(), ['activityTypes', 'dateFrom', 'dateTo', 'fields', 'pageId', 'scope']);
        assert.ok((await toast.textContent()).includes('36'));
        await capture('completed.png');
        const pendingDownload = page.waitForEvent('download');
        await page.getByRole('button', {name: 'Download XLSX', exact: true}).click();
        const download = await pendingDownload;
        await download.saveAs(path.join(artifacts, 'custom-fields-fixture.xlsx'));
        assert.equal(await toast.count(), 0);
        await waitGone(first); // Consumed files cannot be downloaded a second time.

        await page.getByRole('button', {name: 'Limpar seleção'}).click();
        await page.locator('input[value="SUP_HLX"]').check();
        const second = await extract();
        await page.locator(`#toast-job-${second}`).waitFor();
        assert.ok((await toast.textContent()).includes('4'));
        await page.getByRole('button', {name: 'Descartar extração', exact: true}).click();
        await toast.waitFor({state: 'detached'});
        await waitGone(second);

        await page.getByRole('button', {name: 'Selecionar Redes'}).click();
        const third = await extract();
        await page.locator(`#toast-job-${third}`).waitFor();
        await page.setViewportSize({width: 390, height: 844});
        await page.waitForFunction(() => document.documentElement.classList.contains('sidebar-collapsed'));
        await page.mouse.move(0, 0);
        await capture('mobile.png');
        const toastBounds = await toast.boundingBox();
        assert.ok(toastBounds.x >= 0 && toastBounds.x + toastBounds.width <= 390);
        assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));

        // Ignore the toast and leave: the server must remove this result immediately.
        await page.getByRole('link', {name: 'Voltar para relatórios'}).click();
        await waitGone(third);
        assert.equal(fs.existsSync(path.resolve(__dirname, `../instance/efficiency_fixture/reports/eficiencia_operacional/${third}.xlsx`)), false);
        await page.setViewportSize({width: 1440, height: 1000});
        await page.getByRole('link', {name: 'Abrir Eficiência Operacional'}).click();
        assert.equal(await toast.count(), 0);
        assert.equal(await page.evaluate(() => sessionStorage.getItem('ofs-efficiency-job:7')), null);
        await page.getByRole('button', {name: 'Selecionar Casa Cliente'}).click();
        const fourth = await extract();
        await page.reload();
        await waitGone(fourth);
        assert.equal(await toast.count(), 0);
        // Field defaults are restored on a fresh visit, never an old completed result.
        await page.getByRole('button', {name: 'Selecionar Casa Cliente'}).click();
        assert.equal(await page.locator('[data-fields-scope="customer_home"] input:checked').count(), 25);
        await page.getByRole('link', {name: 'Voltar para relatórios'}).click();
        assert.deepEqual(errors, []);
        console.log(JSON.stringify({ok: true, customerColumns: 25, networkColumns: 22, starts: starts.length,
            errors, toastDownload: true, toastDiscard: true, abandonedOnLeave: true, cancelledOnReload: true, screenshots: output}));
    } finally { await browser.close(); }
})().catch(error => {console.error(error); process.exitCode = 1;});
