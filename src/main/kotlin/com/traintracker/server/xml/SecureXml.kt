package com.traintracker.server.xml

import javax.xml.parsers.DocumentBuilderFactory

/** Shared hardened XML factory for untrusted feed and API documents. */
fun secureDocumentBuilderFactory(namespaceAware: Boolean = false): DocumentBuilderFactory =
    DocumentBuilderFactory.newInstance().apply {
        isNamespaceAware = namespaceAware
        setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
        setFeature("http://xml.org/sax/features/external-general-entities", false)
        setFeature("http://xml.org/sax/features/external-parameter-entities", false)
        setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false)
        isXIncludeAware = false
        isExpandEntityReferences = false
    }
