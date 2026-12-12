export default {
  extends: ['@commitlint/config-conventional'],
  // Dependabot writes valid Conventional Commit subjects but long body lines; skip its commits.
  ignores: [(message) => message.includes('Signed-off-by: dependabot[bot]')],
};
