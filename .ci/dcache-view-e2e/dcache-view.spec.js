// End-to-end test for dCache View: OIDC login, file download, logout.
//
// Required environment variables:
//   DV_URL            dCache View URL, e.g. https://localhost:3881/
//   DV_OIDC_PROVIDER  provider name as in frontend.static!dcache-view.oidc-provider-name-list
//   DV_FILE           file to download, relative to the user's home directory,
//                     e.g. test1_1.log or public/test1_1.log
// Optional:
//   DV_OIDC_USER      OIDC (Keycloak) user name  } if both are set the test logs in
//   DV_OIDC_PASSWORD  OIDC (Keycloak) password   } by itself (CI); otherwise you log
//                                                  in yourself in the browser (--headed)
//   DV_API            frontend REST API, defaults to <DV_URL>api/v1/
//   DV_EXPECTED       local file with the expected content of DV_FILE; if not
//                     set, the download only has to be non-empty

const { test, expect } = require('@playwright/test');
const fs = require('fs');

function env(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Environment variable ${name} is not set`);
  }
  return value;
}

const BASE     = env('DV_URL');
const API      = process.env.DV_API || new URL('api/v1/', BASE).href;
const PROVIDER = env('DV_OIDC_PROVIDER');
const USER     = process.env.DV_OIDC_USER;
const PASS     = process.env.DV_OIDC_PASSWORD;
const FILE     = env('DV_FILE');
const EXPECTED = process.env.DV_EXPECTED;

// Exact match on a name, so test1_1.log does not match test1_10.log
function exactly(name) {
  return new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`);
}

// The list row whose name is exactly `name`
function rowNamed(page, name) {
  return page.locator('list-row', {
    has: page.locator('#fileName', { hasText: exactly(name) }),
  });
}

// Ask the frontend whether the browser session is logged in.
// page.request shares the browser's cookies.
async function authStatus(page) {
  const response = await page.request.get(`${API}user`);
  return (await response.json()).status;            // ANONYMOUS | AUTHENTICATED
}

// Open the user menu (top right) and click one of its items.
// Retries, because dCache View may re-render the page (e.g. right after
// login) and close the menu again.
async function openUserMenu(page, item) {
  const entry = page.locator('user-profile-dropdown .item', { hasText: item });
  await expect(async () => {
    if (!await entry.isVisible()) {
      await page.locator('user-profile-dropdown .dropbtn').click();
    }
    await entry.click({ timeout: 2000 });
  }).toPass({ timeout: 30000 });
}

test('dCache View: OIDC login, download, logout', async ({ page }) => {

  await test.step('login via OIDC', async () => {
    await page.goto(BASE);
    expect(await authStatus(page)).toBe('ANONYMOUS');

    // Depending on the setup, dCache View shows either the normal page with the
    // user menu (anonymous access allowed) or the login page right away.
    const oidcButton = page.getByText('Login via an OpenID-Connect account');
    const userMenu = page.locator('user-profile-dropdown .dropbtn');
    await expect(oidcButton.or(userMenu).first()).toBeVisible({ timeout: 30000 });
    if (!await oidcButton.isVisible()) {
      await openUserMenu(page, 'Log in');
    }
    await oidcButton.click();

    // Leaving dCache View for the OP: the authorize URL must carry state (#8311).
    const toProvider = page.waitForURL(url => url.searchParams.has('client_id'));
    await page.locator('.oic-provider-btn', { hasText: PROVIDER }).click();
    await toProvider;
    expect(new URL(page.url()).searchParams.get('state')).toBeTruthy();

    if (USER && PASS) {
      // Automatic login (CI)
      await page.fill('#username', USER);
      await page.fill('#password', PASS);
      await page.click('#kc-login');
    } else {
      // Manual login: username, password and 2FA typed by you in the browser
      console.log('>>> Log in to Keycloak in the browser window (2 min) <<<');
    }

    // Back in dCache View, logged in
    await page.waitForURL(url => url.href.startsWith(BASE), { timeout: 120000 });
    await expect.poll(() => authStatus(page)).toBe('AUTHENTICATED');
  });

  await test.step('download a file', async () => {
    await openUserMenu(page, 'Your home directory');

    // Open each folder on the way (double-click), e.g. "public"
    const parts = FILE.split('/').filter(p => p);
    const fileName = parts.pop();
    for (const dir of parts) {
      await rowNamed(page, dir).dblclick();
    }

    await rowNamed(page, fileName).click({ button: 'right' });

    const download = page.waitForEvent('download');
    await page.locator('namespace-contextual-content #download').click();
    const file = await download;
    expect(file.suggestedFilename()).toBe(fileName);

    // Check the content, not only the name
    const content = fs.readFileSync(await file.path());
    expect(content.length, 'downloaded file is empty').toBeGreaterThan(0);
    if (EXPECTED) {
      expect(content.equals(fs.readFileSync(EXPECTED)),
             `downloaded content differs from ${EXPECTED}`).toBe(true);
    }
  });

  await test.step('logout', async () => {
    await openUserMenu(page, 'Log out');
    // Logout may pass through the OP's end-session page before returning.
    await page.waitForURL(url => url.href.startsWith(BASE));
    await expect.poll(() => authStatus(page)).toBe('ANONYMOUS');
  });
});
