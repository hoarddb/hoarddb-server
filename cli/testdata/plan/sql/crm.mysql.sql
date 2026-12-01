-- MySQL dump 10.13  Distrib 5.7.44, for Linux (x86_64)
--
-- Host: localhost    Database: crm
-- ------------------------------------------------------
-- Server version	5.7.44

/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!40101 SET NAMES utf8 */;

-- No foreign keys are declared in this schema: the tables are MyISAM, as in
-- many older applications, and the links between them are only column names.

DROP TABLE IF EXISTS `accounts`;
CREATE TABLE `accounts` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `name` varchar(200) NOT NULL DEFAULT '',
  `owner_user_id` int(11) DEFAULT NULL,
  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `users`;
CREATE TABLE `users` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `login` varchar(80) NOT NULL,
  `display_name` varchar(200) DEFAULT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `login` (`login`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `groups`;
CREATE TABLE `groups` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `name` varchar(200) NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `group_members`;
CREATE TABLE `group_members` (
  `group_id` int(11) NOT NULL,
  `user_id` int(11) NOT NULL,
  PRIMARY KEY (`group_id`,`user_id`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `account_grants`;
CREATE TABLE `account_grants` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `account_id` int(11) NOT NULL,
  `group_id` int(11) NOT NULL,
  `perm` varchar(10) NOT NULL DEFAULT 'read',
  PRIMARY KEY (`id`),
  KEY `account_id` (`account_id`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `contacts`;
CREATE TABLE `contacts` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `account_id` int(11) NOT NULL,
  `first_name` varchar(100) DEFAULT NULL,
  `last_name` varchar(100) DEFAULT NULL,
  `email` varchar(200) DEFAULT NULL,
  `phone` varchar(40) DEFAULT NULL,
  `city` varchar(100) DEFAULT NULL,
  `notes` text,
  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  KEY `account_id` (`account_id`),
  KEY `name` (`last_name`,`first_name`),
  FULLTEXT KEY `notes_ft` (`notes`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `activities`;
CREATE TABLE `activities` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `contactId` int(11) NOT NULL,
  `kind` varchar(40) NOT NULL,
  `note` text,
  `happened_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  KEY `contact_time` (`contactId`,`happened_at`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `deals`;
CREATE TABLE `deals` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `account_id` int(11) NOT NULL,
  `stage` enum('lead','won','lost') NOT NULL DEFAULT 'lead',
  `value` decimal(12,2) DEFAULT NULL,
  PRIMARY KEY (`id`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

DROP TABLE IF EXISTS `deal_lines`;
CREATE TABLE `deal_lines` (
  `deal_id` int(11) NOT NULL,
  `line_no` int(11) NOT NULL,
  `sku` varchar(60) NOT NULL,
  `quantity` int(11) NOT NULL,
  PRIMARY KEY (`deal_id`,`line_no`)
) ENGINE=MyISAM DEFAULT CHARSET=utf8;

--
-- Temporary table structure for view `visible_accounts`
--

DROP TABLE IF EXISTS `visible_accounts`;
/*!50001 DROP VIEW IF EXISTS `visible_accounts`*/;
SET @saved_cs_client     = @@character_set_client;
SET character_set_client = utf8;
/*!50001 CREATE VIEW `visible_accounts` AS SELECT
 1 AS `id`,
 1 AS `name`,
 1 AS `group_id`*/;
SET character_set_client = @saved_cs_client;

/*!50001 DROP VIEW IF EXISTS `visible_accounts`*/;
/*!50001 CREATE ALGORITHM=UNDEFINED */
/*!50001 VIEW `visible_accounts` AS select `a`.`id` AS `id`,`a`.`name` AS `name`,`g`.`group_id` AS `group_id` from (`accounts` `a` join `account_grants` `g` on((`g`.`account_id` = `a`.`id`))) */;
