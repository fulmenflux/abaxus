# SDK generation from the OpenAPI spec (api/openapi.yaml), Phase 5.
#
# Generated code is NOT committed — sdks/ is gitignored. Run `make sdk-gen`
# on demand (CI, a release job, or locally) whenever you need fresh clients.
# Requires Node (for npx) or Docker; openapi-generator-cli itself is fetched
# on the fly, no local Java/openapi-generator install needed.

SPEC := api/openapi.yaml
SDK_OUT := sdks
GENERATOR := npx --yes @openapitools/openapi-generator-cli generate

.PHONY: sdk-gen sdk-gen-go sdk-gen-ts sdk-gen-python sdk-clean

sdk-gen: sdk-gen-go sdk-gen-ts sdk-gen-python

sdk-gen-go:
	$(GENERATOR) -i $(SPEC) -g go -o $(SDK_OUT)/go \
		--additional-properties=packageName=abaxus,withGoCodegenComment=true

sdk-gen-ts:
	$(GENERATOR) -i $(SPEC) -g typescript-fetch -o $(SDK_OUT)/typescript \
		--additional-properties=npmName=@abaxus/sdk,supportsES6=true

sdk-gen-python:
	$(GENERATOR) -i $(SPEC) -g python -o $(SDK_OUT)/python \
		--additional-properties=packageName=abaxus_sdk

sdk-clean:
	rm -rf $(SDK_OUT)
