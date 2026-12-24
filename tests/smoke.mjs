import { chromium } from 'playwright'
import assert from 'node:assert/strict'
import { mkdir } from 'node:fs/promises'
import { randomUUID } from 'node:crypto'

await mkdir('test-results', { recursive: true })
const browser = await chromium.launch({
  channel: process.env.BROWSER_CHANNEL || 'msedge',
  headless: true,
})
const errors = []
const page = await browser.newPage({ viewport: { width: 1366, height: 900 }, locale: 'zh-CN' })
page.setDefaultTimeout(16000)
page.on('pageerror', (e) => errors.push(e.message))
page.on('dialog', (d) => d.accept())
const button = (name) => page.getByRole('button', { name, exact: true })
const click = (name) => button(name).click()
const shot = (name) => page.screenshot({ path: 'test-results/' + name + '.png', animations: 'disabled' })
const mobile = async (name) => {
  await page.setViewportSize({ width: 390, height: 844 })
  await shot(name + '-mobile')
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true)
  await page.setViewportSize({ width: 1366, height: 900 })
}
const book = 'http://127.0.0.1:' + (process.env.WEBOOK_PORT || 18081)
try {
  const external = []
  page.on('request', (req) => {
    if (new URL(req.url()).origin !== book) external.push(req.url())
  })
  await page.goto(book)
  await button('开始阅读').waitFor()
  await shot('webook')
  await mobile('webook')
  await page.locator('.pin').first().click()
  await click('我的书架')
  assert.equal(await page.locator('.card').count(), 1)
  await click('发现')
  await click('开始阅读')
  await click('还没有账号？免费注册')
  await page.getByLabel('邮箱').fill(randomUUID() + '@example.org')
  await page.getByLabel('密码').fill(randomUUID())
  await click('注册并登录')
  await page.locator('.like').click()
  await page.locator('.liked').waitFor()
  await page.locator('.liked').click()
  await page.locator('.like[aria-pressed=false]').waitFor()
  await page.locator('article .prose p').first().waitFor()
  await click('切换字号')
  await page.locator('.prose.large').waitFor()
  await click('切换字号')
  assert.equal(await page.locator('article form').count(), 0)
  await shot('reader')
  const field = page.getByLabel('评论内容')
  const text = '浏览器联调 ' + randomUUID().slice(0, 6)
  // Drop only the first receipt *after* the server has actually committed.
  // The replay below goes through the unmodified demo HTTP/gRPC stack.
  const keys = []
  const receipts = []
  await page.route('**/articles/pub/*/comments', async (route) => {
    if (route.request().method() !== 'POST') return route.continue()
    const key = route.request().headers()['idempotency-key']
    const response = await route.fetch()
    keys.push(key)
    receipts.push((await response.json()).data)
    if (keys.length === 1) return route.abort('failed')
    await route.fulfill({ response })
  })
  await field.fill(text)
  await click('发表评论')
  await button('确认并重试').waitFor()
  await shot('pending-comment')
  await page.reload()
  await click('开始阅读')
  await button('确认并重试').waitFor()
  assert.equal(await field.inputValue(), text)
  assert.equal((await field.getAttribute('readonly')) !== null, true)
  await click('确认并重试')
  await page.getByText('已确认发布 · 仅保留一条评论').waitFor()
  assert.equal(keys.length, 2)
  assert.ok(keys[0] && keys[0] === keys[1])
  assert.deepEqual(receipts[0], receipts[1])
  assert.equal(await page.locator('.comment p').filter({ hasText: text }).count(), 1)
  console.log('PASS dropped POST response → reload → same key → same receipt → one visible comment')
  await page.locator('.comment').first().getByText('回复', { exact: true }).click()
  await field.fill('收到')
  await click('提交回复')
  await page.locator('.comment').first().getByText(/收到/).waitFor()
  assert.notEqual(keys[1], keys[2])
  await page.locator('.comment').first().scrollIntoViewIfNeeded()
  await shot('discussion')
  for (let i = 0; i < 2; i++) {
    const row = page.locator('.comment').first()
    const count = await page.locator('.comment').count()
    await row.getByText('删除', { exact: true }).click()
    await page.waitForFunction((n) => document.querySelectorAll('.comment').length < n, count)
  }
  await click('读者菜单')
  await click('退出登录')
  await button('登录 / 注册').waitFor()
  assert.deepEqual(external, [])
  assert.deepEqual(errors, [])
  console.log(
    'PASS WeBook: ranking, bookmark, signup/login, like/unlike, article and font size, post/reply/delete, logout',
  )
} catch (e) {
  console.error(errors, (await page.locator('body').innerText()).slice(0, 850))
  await shot('failed')
  throw e
} finally {
  await browser.close()
}
