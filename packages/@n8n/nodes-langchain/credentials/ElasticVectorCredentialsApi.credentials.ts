import {
	ICredentialType,
	INodeProperties,
	IAuthenticateGeneric,
	ICredentialTestRequest,
} from 'n8n-workflow';

export class ElasticVectorCredentialsApi implements ICredentialType {
	name = 'elasticVectorCredentialsApi';
	displayName = 'Elastic Vector API';
	documentationUrl = 'https://www.elastic.co/guide/en/elasticsearch/reference/current/index.html';
	properties: INodeProperties[] = [
		{
			displayName: 'Base URL',
			name: 'baseUrl',
			type: 'string',
			default: '',
			placeholder: 'https://your-elastic-instance:9200',
			required: true,
			description: 'The base URL of your ElasticSearch instance',
		},
		{
			displayName: 'Username',
			name: 'username',
			type: 'string',
			default: '',
			required: true,
			description: 'Username for ElasticSearch authentication',
		},
		{
			displayName: 'Password',
			name: 'password',
			type: 'string',
			typeOptions: {
				password: true,
			},
			default: '',
			required: true,
			description: 'Password for ElasticSearch authentication',
		},
		{
			displayName: 'Ignore SSL Issues',
			name: 'allowUnauthorizedCerts',
			type: 'boolean',
			default: false,
			description: 'Whether to allow self-signed SSL certificates',
		},
	];

	authenticate: IAuthenticateGeneric = {
		type: 'generic',
		properties: {
			headers: {
				Authorization:
					'={{"Basic " + Buffer.from($credentials.username + ":" + $credentials.password).toString("base64")}}',
			},
		},
	};

	// The block below tells how this credential can be tested
	test: ICredentialTestRequest = {
		request: {
			baseURL: '={{$credentials?.baseUrl}}',
			url: '/',
			method: 'GET',
			auth: {
				username: '={{$credentials?.username}}',
				password: '={{$credentials?.password}}',
			},
		},
	};
}
