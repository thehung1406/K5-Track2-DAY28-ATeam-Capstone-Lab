PYTHON ?= python
.PHONY: init models core obs up down stop status test verify verify-alerts
init models core obs up down stop status test verify:
	$(PYTHON) platform/manage.py $@

verify-alerts:
	$(PYTHON) platform/check_pipeline_alerts.py
