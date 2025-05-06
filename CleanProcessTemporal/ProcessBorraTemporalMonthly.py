# Databricks notebook source


# COMMAND ----------
%sql
drop database if exists beliv_prd.tmp_monthly CASCADE;
create database beliv_prd.tmp_montly;

# COMMAND ----------
%sql
drop database if exists beliv_dev.tmp_monthly CASCADE;
create database beliv_dev.tmp_montly;
