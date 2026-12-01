/* Fixed-token validator for the disposable protocol probe only. */
#include "postgres.h"
#include "fmgr.h"
#include "libpq/oauth.h"

PG_MODULE_MAGIC;

static bool
validate(const ValidatorModuleState *state, const char *token, const char *role,
         ValidatorModuleResult *result)
{
    (void) state;
    result->authorized = strcmp(token, "gres-probe-token") == 0;
    result->authn_id = pstrdup(role);
    return true;
}

static const OAuthValidatorCallbacks callbacks = {
    .magic = PG_OAUTH_VALIDATOR_MAGIC,
    .validate_cb = validate,
};

const OAuthValidatorCallbacks *
_PG_oauth_validator_module_init(void)
{
    return &callbacks;
}
