/* eslint-disable @typescript-eslint/no-redundant-type-constituents */
/* eslint-disable @typescript-eslint/consistent-type-imports */
/* eslint-disable @typescript-eslint/no-unsafe-call */
/* eslint-disable @typescript-eslint/no-unsafe-member-access */
/* eslint-disable @typescript-eslint/no-unsafe-argument */
/* eslint-disable @typescript-eslint/no-unsafe-assignment */
/* eslint-disable @typescript-eslint/no-explicit-any */
import { Client } from '@elastic/elasticsearch';
import {
	ElasticVectorSearch,
	type ElasticClientArgs,
} from '@langchain/community/vectorstores/elasticsearch';
import { Document } from '@langchain/core/documents';
import type { Embeddings } from '@langchain/core/embeddings';
import {
	IExecuteFunctions,
	ILoadOptionsFunctions,
	INodeExecutionData,
	INodeProperties,
	INodeType,
	INodeTypeDescription,
	ISupplyDataFunctions,
	NodeConnectionType,
	SupplyData,
	NodeOperationError,
} from 'n8n-workflow';

import { logWrapper } from '@utils/logWrapper';
import { N8nBinaryLoader } from '@utils/N8nBinaryLoader';
import { N8nJsonLoader } from '@utils/N8nJsonLoader';

import { processDocument } from '../shared/processDocuments';

type ElasticSimilarity = 'l2_norm' | 'dot_product' | 'cosine';

const NodeConnectionTypes: NodeConnectionType | any = {
	AiAgent: 'ai_agent',
	AiChain: 'ai_chain',
	AiDocument: 'ai_document',
	AiEmbedding: 'ai_embedding',
	AiLanguageModel: 'ai_languageModel',
	AiMemory: 'ai_memory',
	AiOutputParser: 'ai_outputParser',
	AiRetriever: 'ai_retriever',
	AiReranker: 'ai_reranker',
	AiTextSplitter: 'ai_textSplitter',
	AiTool: 'ai_tool',
	AiVectorStore: 'ai_vectorStore',
	Main: 'main',
} as const;

/**
 * Retrieves a list of available Elasticsearch indices (excluding system indices) and formats them
 * for use in selection UIs.
 *
 * @param this - The context object, expected to implement ILoadOptionsFunctions, providing access to credentials.
 * @returns A promise that resolves to an object containing a `results` array, where each element represents an index
 *          with `name`, `value`, and `description` properties. If an error occurs, returns an empty `results` array.
 *
 * @remarks
 * - Connects to Elasticsearch using credentials obtained from the 'elasticVectorCredentialsApi'.
 * - Excludes system indices (those starting with a dot) from the results.
 * - Handles connection errors gracefully by logging and returning an empty result set.
 */

async function elasticCollectionsSearch(this: ILoadOptionsFunctions): Promise<any> {
	const credentials = await this.getCredentials('elasticVectorCredentialsApi');
	const client = new Client({
		node: credentials.baseUrl as any,
		auth: {
			username: credentials.username as any,
			password: credentials.password as any,
		},
		tls: {
			rejectUnauthorized: !credentials.allowUnauthorizedCerts as any,
		},
		requestTimeout: 60000,
	});

	try {
		const indices = await client.cat.indices({
			index: '*,-.*',
			expand_wildcards: 'open',
			format: 'json',
			h: ['index'],
		});
		const results = (indices as any).map((index: any) => ({
			name: index.index,
			value: index.index,
			description: `Index: ${index.index}`,
		}));
		return { results };
	} catch (e) {
		console.error('Error listing indices:', e);
		return { results: [] };
	}
}

/**
 * Retrieves the list of fields for a specified Elasticsearch index using the field capabilities API.
 *
 * This function authenticates with Elasticsearch using credentials obtained from n8n,
 * creates a client instance, and fetches the available fields for the given index.
 * It returns an array of field objects, each containing the field's name, value, and a description.
 *
 * @param this - The context object, expected to implement ILoadOptionsFunctions, providing access to credentials and node parameters.
 * @returns A promise that resolves to an object containing a `results` array of field metadata, or an empty array if an error occurs.
 *
 * @throws Will log and return an empty result set if there is an error connecting to Elasticsearch or retrieving field information.
 */
async function elasticFieldsSearch(this: ILoadOptionsFunctions): Promise<any> {
	const credentials = await this.getCredentials('elasticVectorCredentialsApi');
	// create Elasticsearch Client
	const client = new Client({
		node: credentials.baseUrl as any,
		auth: {
			username: credentials.username as any,
			password: credentials.password as any,
		},
		tls: {
			rejectUnauthorized: !credentials.allowUnauthorizedCerts as any,
		},
		requestTimeout: 60000, // Set a longer timeout for requests
	});

	// list the indexes in Elasticsearch
	try {
		// get the index field from this.getNodeParameter
		const indexName = this.getNodeParameter('elasticCollection', 0) as any;

		const indexFieldList = await client.fieldCaps({
			index: indexName.value,
			fields: '*',
			types: ['semantic_text', 'sparse_vector', 'dense_vector', 'text'],
		});

		const fieldsResponse = indexFieldList.fields;

		const fieldsName = Object.keys(fieldsResponse);

		const results = fieldsName.map((field: string) => ({
			name: field,
			value: field,
			description: `Field: ${field}`,
		}));

		return { results };
	} catch (e) {
		console.error('Error listing indices:', e);
		return { results: [] };
	}
}

/**
 * Resource locator configuration for selecting Elastic indexes in the node UI.
 *
 * This property defines how users can select an Elastic index, providing a list-based
 * selection mode that leverages the `elasticCollectionsSearch` method to populate available options.
 *
 * @remarks
 * - The locator is required for the node to function.
 * - The default selection mode is 'list', with an empty value.
 *
 * @property {string} displayName - The label shown in the UI for this property.
 * @property {string} name - The internal name used to reference this property.
 * @property {string} type - The type of property, set to 'resourceLocator'.
 * @property {object} default - The default value for the locator, with mode and value.
 * @property {boolean} required - Indicates if this property is mandatory.
 * @property {Array} modes - The available selection modes, currently supporting 'list' mode.
 */
const ElasticCollectionRLC: INodeProperties = {
	displayName: 'Elastic Indexes',
	name: 'elasticCollection',
	type: 'resourceLocator',
	default: { mode: 'list', value: '' },
	required: true,
	modes: [
		{
			displayName: 'From List',
			name: 'list',
			type: 'list',
			typeOptions: {
				searchListMethod: 'elasticCollectionsSearch',
			},
		},
	],
};

/**
 * Defines the configuration for an Elastic Field resource locator property in n8n.
 *
 * This property allows users to select an Elastic field from a list, using a custom search method (`elasticFieldsSearch`).
 * It is displayed when the node is in 'insert' mode and is required for the node's operation.
 *
 * @remarks
 * - The default selection mode is 'list' with the value 'message'.
 * - The property is required and only shown when the `mode` is set to 'insert'.
 * - The list of fields is dynamically populated using the `elasticFieldsSearch` method.
 *
 * @see INodeProperties for the property interface definition.
 */
const ElasticCollectionFields: INodeProperties = {
	displayName: 'Elastic Field',
	name: 'elasticfield',
	type: 'resourceLocator',
	default: { mode: 'list', value: 'message' },
	modes: [
		{
			displayName: 'From Fields',
			name: 'list',
			type: 'list',
			typeOptions: {
				searchListMethod: 'elasticFieldsSearch',
			},
		},
	],
	displayOptions: {
		show: {
			mode: ['insert'],
		},
	},
	required: true,
};

const sharedFileds: INodeProperties[] = [ElasticCollectionRLC, ElasticCollectionFields];

type NodeOperationMode = 'insert' | 'load' | 'retrieve' | 'update' | 'retrieve-as-tool';

export class VectorStoreElasticsearch implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'Elastic Vector Store',
		name: 'vectorStoreElasticsearch',
		group: ['transform'],
		icon: 'file:VectorStoreElasticsearch.svg',
		version: [1, 1.1, 1.2, 1.3],
		description: 'Elastic Node',
		defaults: {
			name: 'Elastic Node Vector Store',
		},
		codex: {
			categories: ['AI'],
			subcategories: {
				AI: ['Vector Stores', 'Tools', 'Root Nodes'],
				'Vector Stores': ['Other Vector Stores'],
				Tools: ['Other Tools'],
			},
			resources: {
				primaryDocumentation: [
					{
						url: 'https://docs.n8n.io/integrations/builtin/vector-stores/elastic-vector-store/',
					},
				],
			},
		},
		credentials: [
			{
				name: 'elasticVectorCredentialsApi',
				required: true,
			},
		],
		inputs: [
			{
				displayName: 'Embedding',
				type: NodeConnectionTypes.AiEmbedding,
				required: true,
				maxConnections: 1,
			},
			{
				displayName: 'data',
				type: NodeConnectionTypes.Main,
				required: false,
				maxConnections: 1,
			},
			{
				displayName: 'Document',
				type: NodeConnectionTypes.AiDocument,
				required: false,
				maxConnections: 1,
			},
		],
		outputs: [
			{
				displayName: 'Vector Store',
				type: NodeConnectionTypes.AiVectorStore,
			},
			{
				displayName: 'results',
				type: NodeConnectionTypes.Main,
			},
		],
		usableAsTool: true,
		properties: [
			{
				displayName: 'Operation Mode',
				name: 'mode',
				type: 'options',
				noDataExpression: true,
				default: '',
				options: [
					{
						name: 'Insert Documents',
						value: 'insert',
						description: 'Insert documents into vector store',
						action: 'Add documents to vector store',
					},
					{
						name: 'Retrieve Documents (As Vector Store for Chain/Tool)',
						value: 'retrieve',
						description:
							'Retrieve documents from vector store to be used as vector store with AI nodes',
						action: 'Retrieve documents for Chain/Tool as Vector Store',
					},
					{
						name: 'Retrieve Documents (As Tool for AI Agent)',
						value: 'retrieve-as-tool',
						description: 'Retrieve documents from vector store to be used as tool with AI nodes',
						action: 'Retrieve documents for AI Agent as Tool',
					},
				],
			},
			...sharedFileds,
			{
				displayName: 'Rerank Results',
				name: 'useReranker',
				type: 'boolean',
				default: true,
				description: 'Whether or not to rerank results',
				displayOptions: {
					show: {
						mode: [],
					},
				},
			},
			{
				displayName: 'Similarity',
				name: 'similarity',
				type: 'options',
				default: 'dot_product',
				options: [
					{
						name: 'Dot Product',
						value: 'dot_product',
						description: 'Dot product similarity measure',
					},
					{
						name: 'Cosine',
						value: 'cosine',
						description: 'Cosine similarity measure',
					},
					{
						name: 'L2 Norm',
						value: 'l2_norm',
						description: 'L2 norm similarity measure',
					},
				],
				displayOptions: {
					show: {
						mode: ['retrieve', 'retrieve-as-tool'],
					},
				},
				description: 'The similarity measure to use for vector search',
			},
			{
				displayName: 'Batch Size',
				name: 'batchSize',
				type: 'number',
				default: 50,
				description: 'The number of documents to process in each batch when inserting documents',
				displayOptions: {
					show: {
						mode: ['insert'],
					},
				},
			},
		],
	};

	methods = { listSearch: { elasticCollectionsSearch, elasticFieldsSearch } };

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][] | any> {
		const embeddings = (await this.getInputConnectionData(
			NodeConnectionTypes.AiEmbedding,
			0,
		)) as Embeddings;

		const documentInput = (await this.getInputConnectionData(NodeConnectionTypes.AiDocument, 0)) as
			| N8nJsonLoader
			| N8nBinaryLoader;

		const items = this.getInputData();
		const credentials = await this.getCredentials('elasticVectorCredentialsApi');
		const indexName: any = this.getNodeParameter('elasticCollection', 0) as string;
		const indexNameValue = indexName.value;

		const client = new Client({
			node: credentials.baseUrl as any,
			auth: {
				username: credentials.username as any,
				password: credentials.password as any,
			},
			tls: {
				rejectUnauthorized: credentials.rejectUnauthorized as any,
			},
			requestTimeout: 60000,
		});

		const clientArgs: ElasticClientArgs = {
			client,
			indexName: indexNameValue,
		};

		const vectorStore: ElasticVectorSearch = new ElasticVectorSearch(embeddings, clientArgs);

		if (this.getNodeParameter('mode', 0) === 'insert') {
			const resultData: INodeExecutionData[] = [];
			const documentsForEmbedding: Array<Document<Record<string, unknown>>> = [];
			const { processedDocuments, serializedDocuments } = await processDocument(
				documentInput,
				items[0],
				0,
			);
			resultData.push(...serializedDocuments);
			documentsForEmbedding.push(...processedDocuments);

			const chunkSize = this.getNodeParameter('batchSize', 0, 50) as number;
			if (chunkSize <= 0) {
				throw new NodeOperationError(this.getNode(), 'Batch size must be a positive integer.', {
					itemIndex: 0,
				});
			}

			for (let i = 0; i < documentsForEmbedding.length; i += chunkSize) {
				const chunk = documentsForEmbedding.slice(i, i + chunkSize);
				try {
					await vectorStore.addDocuments(chunk);
				} catch (error) {
					// Handle the error and continue indexing
					console.error(`Error indexing chunk ${i / chunkSize + 1}:`, error);
					throw new NodeOperationError(
						this.getNode(),
						`Error indexing chunk ${i / chunkSize + 1}: ${error.message}`,
						{ itemIndex: 0 },
					);
				}
			}
			return [resultData];
		}
	}

	async supplyData(this: ISupplyDataFunctions, itemIndex: number): Promise<SupplyData> {
		const mode = this.getNodeParameter('mode', 0) as NodeOperationMode;

		const embeddings = (await this.getInputConnectionData(
			NodeConnectionTypes.AiEmbedding,
			0,
		)) as Embeddings;

		const credentials = await this.getCredentials('elasticVectorCredentialsApi');

		const client = new Client({
			node: credentials.baseUrl as any,
			auth: {
				username: credentials.username as any,
				password: credentials.password as any,
			},
			tls: {
				rejectUnauthorized: credentials.rejectUnauthorized as any,
			},
			requestTimeout: 60000,
		});

		const indexName = this.getNodeParameter('elasticCollection', itemIndex, '', {
			extractValue: true,
		}) as string;

		const clientArgs: ElasticClientArgs = {
			client,
			indexName,
			vectorSearchOptions: {
				similarity: this.getNodeParameter('similarity', 0, 'dot_product') as ElasticSimilarity,
			},
		};

		const vectorStore = new ElasticVectorSearch(embeddings, clientArgs);

		// Wrap the asRetriever method to log all its input parameters without changing its return type
		if (typeof vectorStore.asRetriever === 'function') {
			const originalAsRetriever = vectorStore.asRetriever.bind(vectorStore);
			vectorStore.asRetriever = function (...args: any[]) {
				const result = originalAsRetriever(...args);
				return result;
			};
		} else {
			console.warn('vectorStore.asRetriever is not a function');
		}

		if (mode === 'retrieve' || mode === 'retrieve-as-tool') {
			return {
				response: logWrapper(vectorStore, this),
			};
		}
		throw new NodeOperationError(
			this.getNode(),
			'Only the "retrieve" and "retrieve-as-tool" operation mode is supported to supply data',
		);
	}
}
