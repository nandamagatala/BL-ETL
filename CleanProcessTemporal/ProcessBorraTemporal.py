# Databricks notebook source


# COMMAND ----------
%sql
drop database if exists beliv_prd.tmp CASCADE;
create database beliv_prd.tmp;

# COMMAND ----------
%sql
drop database if exists beliv_dev.tmp CASCADE;
create database beliv_dev.tmp;