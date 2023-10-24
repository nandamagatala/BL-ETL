# Databricks notebook source


# COMMAND ----------
%sql
drop database if exists beliv_prd.tmp;
create database beliv_prd.tmp;

# COMMAND ----------
%sql
drop database if exists beliv_dev.tmp;
create database beliv_dev.tmp;