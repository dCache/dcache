// Playwright configuration for the dCache View end-to-end test.
module.exports = {
  testDir: '.',
  timeout: 180000,
  use: {
    headless: true,
    ignoreHTTPSErrors: true,          // test instances use self-signed certificates
    screenshot: 'only-on-failure',
    trace: 'retain-on-failure',       // open with: npx playwright show-trace <file>
  },
  reporter: [
    ['list'],
    ['junit', { outputFile: 'dcache-view-report.xml' }],   // picked up by GitLab CI
  ],
};
