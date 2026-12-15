PYTHON ?= python
.PHONY: init models core obs up down stop status test verify
init models core obs up down stop status test verify:
	$(PYTHON) platform/manage.py $@
