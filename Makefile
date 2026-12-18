.SUFFIXES:

package:
	cd $(plugin);\
	rm -Rf dist;\
	python -m build

install-pip-setuptools:
	python -m pip install -U pip setuptools wheel

lint:
	pre-commit run -a --hook-stage manual ruff-$(plugin) && pre-commit run trailing-whitespace --all-files && pre-commit run end-of-file-fixer --all-files && pre-commit run check-yaml --all-files && pre-commit run check-added-large-files --all-files && pre-commit run check-case-conflict --all-files && pre-commit run check-merge-conflict --all-files && pre-commit run debug-statements --all-files && pre-commit run black-$(plugin) --all-files --hook-stage manual && pre-commit run bandit --all-files --hook-stage manual
	$(MAKE) mypy

mypy:
	cd $(plugin) && mypy $(subst -,_,$(plugin)) --ignore-missing-imports

test:
	cd $(plugin) && pytest tests --cov-config pyproject.toml --numprocesses 4 --dist loadfile

e2e-tests:
	cd $(plugin) && behave

install-test-requirements:
	cd $(plugin) && uv pip install ".[test]"

install-lint-requirements:
	cd $(plugin) && uv pip install ".[lint]"

install-pre-commit:
	pre-commit install --install-hooks

uninstall-pre-commit:
	pre-commit uninstall
	pre-commit uninstall --hook-type pre-push

sign-off:
	echo "git interpret-trailers --if-exists doNothing \c" >> .git/hooks/commit-msg
	echo '--trailer "Signed-off-by: $$(git config user.name) <$$(git config user.email)>" \c' >> .git/hooks/commit-msg
	echo '--in-place "$$1"' >> .git/hooks/commit-msg
	chmod +x .git/hooks/commit-msg

## kedro-datasets specific

# kedro-datasets related only
test-no-spark: dataset-doctests-no-spark
	cd kedro-datasets && pytest tests --no-cov --ignore tests/spark --ignore tests/databricks --numprocesses 4 --dist loadfile

benchmark-datasets:
	cd kedro-datasets && asv check -E existing


# kedro-datasets/snowflake tests skipped from default scope
test-snowflake-only:
	cd kedro-datasets && pytest --no-cov --numprocesses 1 --dist loadfile -m snowflake
	cd kedro-datasets && pytest kedro_datasets/snowflake --doctest-modules --doctest-continue-on-failure --no-cov

build-datasets-docs:
	# Build the site with Zensical. NOTE: Zensical has no --strict mode yet, so
	# broken internal links/anchors are not caught at build time; link checking
	# (internal + external) is handled separately by lychee: kedro-datasets/lychee.toml
	cd kedro-datasets && zensical build --clean
	$(MAKE) datasets-agent-markdown

# Post-build step that makes the Kedro-Datasets docs easier for AI agents to read. Run after
# `zensical build`. Writes a Markdown copy of every page and llms-full.txt into site/, checks
# docs/llms.txt against the build and the nav, then stamps the Read the Docs version into the
# links (a no-op outside Read the Docs).
datasets-agent-markdown:
	cd kedro-datasets && python tools/emit_agent_markdown.py --site-dir=site \
		--canary=api/kedro_datasets/pandas.CSVDataset/index.html \
		--canary-min-chars=3000 \
		--bundle=llms-full.txt \
		--bundle-exclude-prefix=readme \
		--bundle-title="Kedro-Datasets documentation" \
		--bundle-summary="All Kedro-Datasets documentation in one file. See llms.txt for the curated index." \
		--url-placeholder=https://docs.kedro.org/projects/kedro-datasets/en/stable/ \
		--agent-docs="Index: https://docs.kedro.org/projects/kedro-datasets/en/stable/llms.txt; full documentation: https://docs.kedro.org/projects/kedro-datasets/en/stable/llms-full.txt"
	cd kedro-datasets && python tools/check_llms_txt.py
	cd kedro-datasets && python tools/stamp_llms_txt.py --placeholder=https://docs.kedro.org/projects/kedro-datasets/en/stable/ \
		--site-dir=site --filename=llms.txt --filename=llms-full.txt

fix-markdownlint:
	npm install -g markdownlint-cli2
	# markdownlint rules are defined in .markdownlint.yaml
	markdownlint-cli2 --config kedro-datasets/.markdownlint.yaml --fix "kedro-datasets/docs/**/*.md"

# Run test_tensorflow_model_dataset separately, because these tests are flaky when run as part of the full test-suite
dataset-tests: dataset-doctests
	cd kedro-datasets && pytest tests --cov-config pyproject.toml --numprocesses 4 --dist loadfile --ignore tests/tensorflow --ignore tests/databricks --ignore tests/spark --cov-fail-under=0
	cd kedro-datasets && pytest tests/spark --cov-config pyproject.toml --cov-append
	cd kedro-datasets && pytest tests/tensorflow/test_tensorflow_model_dataset.py --no-cov
	cd kedro-datasets && pytest tests/databricks --no-cov

extra_pytest_args-no-spark=--ignore kedro_datasets/databricks --ignore kedro_datasets/spark
extra_pytest_args=
dataset-doctest%:
	if [ "${*}" != 's-no-spark' ] && [ "${*}" != 's' ]; then \
	  echo "make: *** No rule to make target \`${@}\`.  Stop."; \
	  exit 2; \
	fi; \
    \
	# The ignored datasets below require complicated setup with cloud/database clients or network model download which is overkill for the doctest examples.
	cd kedro-datasets && pytest kedro_datasets --doctest-modules --doctest-continue-on-failure --no-cov \
	  --ignore kedro_datasets/huggingface/transformer_pipeline_dataset.py \
	  --ignore kedro_datasets/pandas/gbq_dataset.py \
	  --ignore kedro_datasets/partitions/partitioned_dataset.py \
	  --ignore kedro_datasets/redis/redis_dataset.py \
	  --ignore kedro_datasets/snowflake/snowpark_dataset.py \
	  --ignore kedro_datasets/spark/gbq_dataset.py \
	  --ignore kedro_datasets/spark/spark_hive_dataset.py \
	  --ignore kedro_datasets/spark/spark_jdbc_dataset.py \
	  $(extra_pytest_arg${*})
